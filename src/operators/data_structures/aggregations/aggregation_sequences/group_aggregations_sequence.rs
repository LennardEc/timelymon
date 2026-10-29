use std::fmt::{Debug, Formatter};
use std::ops::Range;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrInterval::{Interval, Point};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrIntervalReturn::{RInterval, RPoint};
use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic_term;
use crate::core::run::{Run, RunSet};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::progress::output::{OutputStage, EMISSION_CHECKS};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::types::TransmissionRange;
use crate::types::TransmissionRange::{Multiple, Single};

#[derive(Clone)]
enum AggrInterval {
    Point(usize, Box<dyn AggregationLogic>),
    Interval(usize, usize, Box<dyn AggregationLogic>),
}

impl Debug for AggrInterval {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Point(a, agg) => f.write_str(&*format!("Point({:?}, {:?})", a, agg.clone().extract())),
            Interval(a, b, agg) => f.write_str(&*format!(
                "Interval({:?}, {:?}, {:?})",
                a,
                b,
                agg.clone().extract()
            )),
        }
    }
}

impl AggrInterval {
    pub fn lower(&self) -> usize {
        match self {
            Point(a, _) | Interval(a, _, _) => *a,
        }
    }

    pub fn upper(&self) -> usize {
        match self {
            Point(a, _) | Interval(_, a, _) => *a,
        }
    }
}

enum AggrIntervalReturn {
    RPoint(usize, Constant),
    RInterval(usize, usize, Constant),
}

pub struct GroupAggregationSeqs {
    sats: Vec<AggrInterval>,
    aggregation_func: AggFunc,
    /// The time points this group has released (`release` up to its bound,
    /// `release_range` its window): they are final, so an insert there is
    /// clipped away. The set lives with the group: a group dropped once empty
    /// and created again starts without it.
    released: RunSet,
    /// Lowest index of `sats` an insert has changed since the sequence was last merged
    /// (adjacent intervals with equal aggregates joined). `None`: fully merged.
    unmerged_from: Option<usize>,
}

#[derive(Debug)]
enum Position {
    Start,
    Inside(usize, usize),
    Insert(usize),
    End,
}

impl GroupAggregationSeqs {
    pub fn init(agg_fn: AggFunc) -> Self {
        GroupAggregationSeqs {
            sats: Vec::with_capacity(2),
            aggregation_func: agg_fn,
            released: RunSet::new(),
            unmerged_from: None,
        }
    }

    /// Inserts like `range_insert` but leaves the joining of equal adjacent aggregates to
    /// `merge_pending`, so an operator that inserts many terms into a group in one step merges
    /// the group once instead of after every insert. Returns true when the sequence was fully
    /// merged before this insert (the caller then knows the group still needs a merge).
    pub fn insert_unmerged(self: &mut Self, cst: Constant, ranges: Vec<Range<usize>>) -> bool {
        let was_merged = self.unmerged_from.is_none();
        self.range_insert_unmerged(cst, ranges_to_transmission_range(ranges));
        was_merged && self.unmerged_from.is_some()
    }

    /// Joins equal adjacent aggregates from the lowest index changed since the last merge. The
    /// sequence is fully merged below that index, so merging from the element before it
    /// restores a fully merged sequence: only the changed part is visited.
    pub fn merge_pending(self: &mut Self) {
        if let Some(from) = self.unmerged_from.take() {
            combine_adjacent_from(&mut self.sats, from.saturating_sub(1));
        }
    }

    /// `[from, up_to]` minus the released set, as sorted disjoint ranges. A
    /// released ISLAND can split one incoming range into several, which is why
    /// this returns a vector.
    fn unreleased_parts(&self, from: usize, up_to: usize) -> Vec<(usize, usize)> {
        debug_assert!(up_to < usize::MAX, "an insert at the top of the domain");
        self.released.gaps_in(from, up_to + 1).map(|r| (r.lo, r.hi)).collect()
    }

    /// The first time point of `[lo, hi]` this group has released.
    pub fn first_released_in(&self, lo: usize, hi: usize) -> Option<usize> {
        let mut next = lo;
        for gap in self.released.gaps_in(lo, hi.saturating_add(1)) {
            if gap.lo > next {
                return Some(next);
            }
            next = gap.hi + 1;
        }
        (next <= hi).then_some(next)
    }

    /// Debug and checks builds refuse a verdict of the operand at a time point
    /// of `lo..=hi` that `group` has released: a released aggregate is final,
    /// and `range_insert` would clip the verdict away. Every release rule
    /// releases only time points whose whole window is settled, so such a
    /// verdict comes only from an input outside the contract.
    pub fn check_unreleased(&self, group: &[Constant], lo: usize, hi: usize) {
        if !EMISSION_CHECKS {
            return;
        }
        if let Some(tp) = self.first_released_in(lo, hi) {
            panic!("an aggregation got its operand's verdict at time point {tp} of group {group:?}, which it has released");
        }
    }

    /// Record `[from, up_to]` as emitted, coalescing with what is there.
    fn mark_released(&mut self, from: usize, up_to: usize) {
        if from > up_to {
            return;
        }
        self.released.insert(Run::new(from, up_to));
    }

    pub fn range_insert(self: &mut Self, cst: Constant, ranges: Vec<TransmissionRange>) {
        self.range_insert_unmerged(cst, ranges);
        self.merge_pending();
    }

    fn range_insert_unmerged(self: &mut Self, cst: Constant, ranges: Vec<TransmissionRange>) {
        for range in ranges {
            // Released tps are final: CLIP away the parts already emitted and
            // keep the rest. Never drop the whole range on an overlap: a
            // released island in the middle splits it in two, and discarding
            // the surviving ends would lose live contributions.
            //
            // Not an assert here: this sequence's tests exercise the clipping
            // on purpose (`released_time_points_clip_late_inserts`). Every
            // aggregation calls `check_unreleased` before it inserts, the
            // grouped ones through `AggregationTable`, so debug and checks
            // builds refuse an insert at a time point the group has released.
            // A group the table dropped once empty and created again has
            // released nothing (`released`), so nothing clips or refuses the
            // insert there.
            for (lo, hi) in self.unreleased_parts(range.start(), range.end()) {
                let range = if lo == hi { Single(lo) } else { Multiple(lo, hi) };
                self.range_insert_one(cst.clone(), range);
            }
        }
    }

    fn range_insert_one(self: &mut Self, cst: Constant, range: TransmissionRange) {
        {
            //println!("==========\n  Before extend {:?}", self.sats);
            match find_relevant_interval(&self.sats, range.clone()) {
                Position::Inside(start_ind, upper_ind) => {
                    //println!("start index {:?}   upper index {:?}", start_ind, upper_ind);
                    self.note_changed(start_ind);
                    let tail = self.sats.split_off(upper_ind + 1);
                    let mut merged = Vec::with_capacity((start_ind..upper_ind + 1).len() + 1);
                    merged.append(&mut merge_intervals(
                        &mut self.sats.drain(start_ind..).collect(),
                        cst.clone(),
                        range,
                        self.aggregation_func,
                    ));
                    self.sats.extend(merged);
                    self.sats.extend(tail);
                }
                Position::Insert(index) => {
                    let val = match range {
                        Single(a) => Point(
                            a,
                            init_aggregation_logic_term(self.aggregation_func, cst.clone()),
                        ),
                        Multiple(a, b) => Interval(
                            a,
                            b,
                            init_aggregation_logic_term(self.aggregation_func, cst.clone()),
                        ),
                    };
                    self.note_changed(index);
                    self.sats.insert(index, val)
                }
                Position::Start => {
                    let val = match range {
                        Single(a) => Point(
                            a,
                            init_aggregation_logic_term(self.aggregation_func, cst.clone()),
                        ),
                        Multiple(a, b) => Interval(
                            a,
                            b,
                            init_aggregation_logic_term(self.aggregation_func, cst.clone()),
                        ),
                    };
                    self.note_changed(0);
                    if self.sats.is_empty() {
                        self.sats.push(val);
                    } else {
                        self.sats.insert(0, val);
                    }
                }
                Position::End => {
                    let new = init_aggregation_logic_term(self.aggregation_func, cst.clone());
                    let new_elem = match range {
                        Single(a) => Point(a, new),
                        Multiple(a, b) => Interval(a, b, new),
                    };
                    self.note_changed(self.sats.len());
                    self.sats.push(new_elem)
                }
            }
            //println!("  After extend {:?}\n==========", self.sats);
        }
    }

    /// An insert changes `sats` at `index` and above only, so the lowest such index bounds
    /// what a merge has to look at.
    fn note_changed(self: &mut Self, index: usize) {
        self.unmerged_from = Some(self.unmerged_from.map_or(index, |from| from.min(index)));
    }

    pub fn insert(self: &mut Self, cst: Constant, ranges: Vec<Range<usize>>) {
        self.range_insert(cst, ranges_to_transmission_range(ranges));
    }

    /// Lowest timepoint still parked in this group's aggregate sequence
    /// (`sats` is kept sorted by position). Aggregation operators must never
    /// downgrade their capability past this position: parked aggregates are
    /// emitted later (release / EOS release_all) at their own timepoint.
    pub fn lowest_pending_tp(&self) -> Option<usize> {
        self.sats.first().map(|aggr| aggr.lower())
    }

    /// The positions still parked, one span per aggregate, ascending.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub fn pending_spans(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.sats.iter().map(|aggr| (aggr.lower(), aggr.upper()))
    }

    pub fn release_all(
        self: &mut Self,
        group: Vec<Constant>,
        res: &mut OutputStage,
    ) {
        self.merge_pending();
        let mut tmp_group = Vec::with_capacity(group.len() + 1);
        tmp_group.push(Int(0));
        tmp_group.extend(group);
        for aggr in self.sats.iter_mut() {
            match aggr {
                Point(a, agg) => {
                    tmp_group[0] = agg.extract();
                    res.push_transmission(tmp_group.clone(), vec![Single(*a)]);
                }
                Interval(a, b, agg) => {
                    tmp_group[0] = agg.extract();
                    res.push_transmission(tmp_group.clone(), vec![Multiple(*a, *b)]);
                }
            }
        }
        self.sats.clear();
    }

    /// Release exactly the parked aggregates lying inside `[from, up_to]`,
    /// keeping everything outside it. `release`'s prefix drain cannot express
    /// this: on a gapped input the releasable positions are a RANGE, not a
    /// prefix, because the aggregates whose window still overlaps a live
    /// time-point stay parked BELOW the ones that are ready.
    ///
    /// `release_range(0, up_to)` is `release(up_to)` exactly, which is the
    /// property `release_range_from_zero_matches_release` pins: same emissions,
    /// same order, same survivors, same released set.
    ///
    /// Partial aggregates split at both ends, mirroring `release`'s single-ended
    /// split: the part inside the window is emitted at its own positions and the
    /// remainders stay parked carrying the same aggregate value. Emission order
    /// is ascending, as `sats` is sorted by position.
    pub fn release_range(
        self: &mut Self,
        from: usize,
        up_to: usize,
        group: Vec<Constant>,
        res: &mut OutputStage,
    ) -> CleanUp {
        self.merge_pending();
        if from > up_to {
            // Empty window: nothing to do, and in particular NOTHING may be
            // recorded as released.
            return if self.sats.is_empty() { CleanUp::CleanUp } else { Keep };
        }

        fn rebuild(lo: usize, hi: usize, agg: Box<dyn AggregationLogic>) -> AggrInterval {
            // Never a degenerate `Interval(x, x)`; the rest of the file assumes
            // a one-tp span is a `Point`.
            if lo == hi { Point(lo, agg) } else { Interval(lo, hi, agg) }
        }

        let mut kept: Vec<AggrInterval> = Vec::with_capacity(self.sats.len() + 1);
        let mut emitted: Vec<AggrIntervalReturn> = Vec::new();
        for aggr in self.sats.drain(..) {
            let (lo, hi) = (aggr.lower(), aggr.upper());
            // An INVERTED element (lower > upper) is "disjoint" from every
            // window under this test, so it would never drain. It is not
            // supposed to exist; `merge_multiple`'s missing `a == end -> Point`
            // guard manufactures a degenerate `Interval(x, x)`, which a later
            // insert turns into `Interval(x+1, x)`. `release`'s prefix scan
            // happens to drain those because it tests the UPPER bound. Fail
            // loudly in debug rather than leaking them silently.
            debug_assert!(lo <= hi, "inverted aggregate {lo}..{hi} in sats");
            if hi < from || lo > up_to {
                kept.push(aggr); // disjoint from the window
                continue;
            }
            let mut agg = match aggr {
                Point(_, agg) => agg,
                Interval(_, _, agg) => agg,
            };
            // Extract BEFORE cloning for the remainders, the same order
            // `release`'s split arm uses.
            let value = agg.extract();
            if lo < from {
                kept.push(rebuild(lo, from - 1, agg.clone()));
            }
            let (elo, ehi) = (lo.max(from), hi.min(up_to));
            emitted.push(if elo == ehi {
                RPoint(elo, value)
            } else {
                RInterval(elo, ehi, value)
            });
            if hi > up_to {
                kept.push(rebuild(up_to + 1, hi, agg.clone()));
            }
        }
        self.sats = kept;

        let mut tmp_group = Vec::with_capacity(group.len() + 1);
        tmp_group.push(Int(0));
        tmp_group.extend(group);
        for aggr in emitted {
            match aggr {
                RPoint(a, agg) => {
                    tmp_group[0] = agg;
                    res.push_transmission(tmp_group.clone(), vec![Single(a)]);
                }
                RInterval(a, b, agg) => {
                    tmp_group[0] = agg;
                    res.push_transmission(tmp_group.clone(), vec![Multiple(a, b)]);
                }
            }
        }

        // The released marker is a SET, so it records exactly the window that
        // was emitted, for any `from`. The earlier scalar could only express a
        // prefix and so advanced solely on `from == 0`, which left it INERT for
        // every erosion caller (all six pass `from > 0` by construction) and
        // left `range_insert`'s clamp inert with it.
        //
        // Testing what is PARKED instead (`sats.first().lower() > up_to`) is
        // WRONG and was the first version here: a group with nothing parked
        // below the window passes that test trivially, so `release_range(5, 10)`
        // on a group holding only `Point(20)` would record 0..=10 as released
        // and then silently discard the legitimate tp 3 arriving once the live
        // island cleared. Parked is not the same as settled.
        //
        {
            self.mark_released(from, up_to);
        }

        if self.sats.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    }

    /// `release_range` of the one group of an aggregation without group-by,
    /// which has a value at every time point: the time points of the window
    /// that the sequence has not released and holds no aggregate at get
    /// `default`.
    pub fn release_range_or_default(
        self: &mut Self,
        from: usize,
        up_to: usize,
        default: &Constant,
        res: &mut OutputStage,
    ) {
        if from <= up_to {
            for gap in self.released.gaps_in(from, up_to + 1) {
                // the parked aggregates are sorted and disjoint
                let first = self.sats.partition_point(|aggr| aggr.upper() < gap.lo);
                let mut next = gap.lo;
                for aggr in self.sats[first..].iter().take_while(|aggr| aggr.lower() <= gap.hi) {
                    if next < aggr.lower() {
                        res.push_transmission(vec![default.clone()], vec![Run::new(next, aggr.lower() - 1).into()]);
                    }
                    next = aggr.upper() + 1;
                }
                if next <= gap.hi {
                    res.push_transmission(vec![default.clone()], vec![Run::new(next, gap.hi).into()]);
                }
            }
        }
        self.release_range(from, up_to, Vec::new(), res);
    }

    pub fn release(
        self: &mut Self,
        up_to: usize,
        group: Vec<Constant>,
        res: &mut OutputStage,
    ) -> CleanUp {
        self.merge_pending();
        let mut index: Option<usize> = None;
        let mut special_case: bool = false;

        for (i, aggr_inf) in self.sats.iter().enumerate() {
            match aggr_inf {
                Point(a, _) if *a <= up_to => index = Some(i),
                Point(_, _) => break,
                Interval(_, b, _) if *b <= up_to => index = Some(i),
                Interval(a, b, _) if up_to < *b && up_to >= *a => {
                    index = Some(i);
                    special_case = true;
                    break;
                }
                Interval(_, _, _) => break,
            }
        }

        if let Some(ind) = index {
            let mut tail = Vec::with_capacity(1);
            let tmp_range = match special_case {
                false => ..ind + 1,
                true => {
                    if let Some(Interval(a, b, agg)) = self.sats.get_mut(ind) {
                        let new_elem = if *a == up_to {
                            RPoint(*a, agg.extract())
                        } else {
                            RInterval(*a, up_to, agg.extract())
                        };

                        tail.push(new_elem);
                        *self.sats.get_mut(ind).unwrap() = if up_to + 1 == *b {
                            Point(*b, agg.clone())
                        } else {
                            Interval(up_to + 1, *b, agg.clone())
                        };
                    }
                    ..ind
                }
            };

            let mut tmp_group = Vec::with_capacity(group.len() + 1);
            tmp_group.push(Int(0));
            tmp_group.extend(group.clone());
            for aggr in self.sats.drain(tmp_range) {
                match aggr {
                    Point(a, mut agg) => {
                        tmp_group[0] = agg.extract();
                        res.push_transmission(tmp_group.clone(), vec![Single(a)]);
                    }
                    Interval(a, b, mut agg) => {
                        tmp_group[0] = agg.extract();
                        res.push_transmission(tmp_group.clone(), vec![Multiple(a, b)]);
                    }
                }
            }

            for aggr in tail {
                match aggr {
                    RPoint(a, agg) => {
                        tmp_group[0] = agg;
                        res.push_transmission(tmp_group.clone(), vec![Single(a)]);
                    }
                    RInterval(a, b, agg) => {
                        tmp_group[0] = agg;
                        res.push_transmission(tmp_group.clone(), vec![Multiple(a, b)]);
                    }
                }
            }
        }
        // Record the point of no return: everything <= up_to has now been
        // emitted exactly once for this group.
        self.mark_released(0, up_to);
        if self.sats.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    }
}

/// Joins adjacent intervals with equal aggregates in `intervals[from..]`, keeping the first
/// aggregate of each run. Elements are moved, never cloned: the former full pass rebuilt the
/// whole sequence after every insert and cloned every boxed aggregate it kept, so a group's
/// insert cost grew with the group's whole sequence (the S7 mass-deletion hours, 2026-10-11).
fn combine_adjacent_from(intervals: &mut Vec<AggrInterval>, from: usize) {
    if from + 1 >= intervals.len() {
        return;
    }
    let mut rest = intervals.drain(from..);
    let mut current = rest.next().unwrap();
    let mut out = Vec::with_capacity(rest.len() + 1);
    for next in rest {
        let joins = next.lower() == current.upper() + 1 && aggregate(&current) == aggregate(&next);
        if joins {
            let end = next.upper();
            current = match current {
                Point(x, logic) | Interval(x, _, logic) => Interval(x, end, logic),
            };
        } else {
            out.push(std::mem::replace(&mut current, next));
        }
    }
    out.push(current);
    intervals.extend(out);
}

fn aggregate(interval: &AggrInterval) -> &Box<dyn AggregationLogic> {
    match interval {
        Point(_, logic) | Interval(_, _, logic) => logic,
    }
}

fn merge_intervals(
    sats: &mut Vec<AggrInterval>,
    cst: Constant,
    r: TransmissionRange,
    agg_f: AggFunc,
) -> Vec<AggrInterval> {
    if sats.len() == 1 {
        merge_one(sats, cst, r, agg_f)
    } else {
        merge_multiple(sats, cst, r, agg_f)
    }
}

fn merge_multiple(
    sats: &mut Vec<AggrInterval>,
    cst: Constant,
    r: TransmissionRange,
    agg_f: AggFunc,
) -> Vec<AggrInterval> {
    //println!("    Multiple {:?}\n       Sats {:?}", r, sats);
    let mut res = Vec::new();
    let (start, end) = (r.start(), r.end());

    let first = match sats.remove(0) {
        Point(a, mut agg) => {
            if start < a {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if start + 1 == a {
                    res.push(Point(start, new));
                } else {
                    res.push(Interval(start, a - 1, new));
                }
            }
            agg.add_cst(cst.clone());
            res.push(Point(a, agg));
            a
        }
        Interval(a, b, mut agg) => {
            if start < a {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if start + 1 == a {
                    res.push(Point(start, new));
                } else {
                    res.push(Interval(start, a - 1, new));
                }
                agg.add_cst(cst.clone());
                res.push(Interval(a, b, agg));
            } else if a < start {
                if a + 1 == start {
                    res.push(Point(a, agg.clone()));
                } else {
                    res.push(Interval(a, start - 1, agg.clone()));
                }
                agg.add_cst(cst.clone());
                if start == b {
                    res.push(Point(start, agg));
                } else {
                    res.push(Interval(start, b, agg));
                }
            } else {
                // a == start
                agg.add_cst(cst.clone());
                res.push(Interval(a, b, agg));
            }
            b
        }
    };

    let mut tail = Vec::new();
    let last = match sats.pop().unwrap() {
        Point(a, mut agg) => {
            agg.add_cst(cst.clone());
            tail.push(Point(a, agg));
            if a < end {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if a + 1 == end {
                    tail.push(Point(end, new));
                } else {
                    tail.push(Interval(a + 1, end, new));
                }
            }
            a
        }
        Interval(a, b, mut agg) => {
            //println!("xxxxxx");
            if b < end {
                //println!("  1");
                agg.add_cst(cst.clone());
                tail.push(Interval(a, b, agg));

                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if b + 1 == end {
                    tail.push(Point(end, new));
                } else {
                    tail.push(Interval(b + 1, end, new));
                }
            } else if end < b {
                //println!("  2    {:?}", (a,b));
                let old = agg.clone();
                agg.add_cst(cst.clone());
                // A one-time-point span must be a `Point`: `Interval(x, x)` is
                // degenerate and the rest of the file does not expect it. This
                // guard was missing here while every sibling site has it,
                // including the one three lines below and the exact analogue in
                // `merge_one`. Without it an insert whose end lands on the last
                // overlapping element's start produced `Interval(x, x)`, which
                // `release` then emitted as `Multiple(x, x)` (a one-tp verdict
                // printing as "1-1"), and which a LATER insert turned into an
                // inverted `Interval(x+1, x)` that breaks the sortedness
                // `lowest_pending_tp` documents and underflow-panics
                // `TransmissionRange::length()`.
                if a == end {
                    tail.push(Point(end, agg));
                } else {
                    tail.push(Interval(a, end, agg));
                }

                if end + 1 == b {
                    tail.push(Point(b, old));
                } else {
                    tail.push(Interval(end + 1, b, old));
                }
            } else {
                //println!("  3");
                agg.add_cst(cst.clone());
                tail.push(Interval(a, b, agg));
            }
            a
        }
    };

    //println!("     Res after first and last {:?}\n      Sats {:?}", res, sats);

    sats.iter_mut().for_each(|elem| match elem {
        Point(_, agg) | Interval(_, _, agg) => {
            agg.add_cst(cst.clone());
        }
    });

    let mut mid = Vec::with_capacity(sats.len());
    let mut iter = sats.drain(..).peekable();
    while let Some(elem) = iter.next() {
        //println!("  In mid {:?}", elem);
        let elem_last = elem.upper();
        mid.push(elem);
        if let Some(next) = iter.peek() {
            let next_first = next.lower();
            if !(elem_last + 1 == next_first) {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if next_first - (elem_last + 1) == 1 {
                    mid.push(Point(elem_last + 1, new));
                } else {
                    mid.push(Interval(elem_last + 1, next_first - 1, new));
                }
            }
        }
    }

    if let Some(first_elem) = mid.first() {
        // fill the hole between the first element and the first middle element
        let elem_first = first_elem.lower();
        if first + 1 < elem_first {
            let new = init_aggregation_logic_term(agg_f, cst.clone());
            if first + 2 == elem_first {
                res.push(Point(first + 1, new));
            } else {
                res.push(Interval(first + 1, elem_first - 1, new));
            }
        }
    }

    if let Some(last_elem) = mid.last() {
        // fill the hole between the last middle element and the last element
        let elem_last = last_elem.upper();
        if elem_last + 1 < last {
            let new = init_aggregation_logic_term(agg_f, cst.clone());
            if elem_last + 2 == last {
                mid.push(Point(elem_last + 1, new));
            } else {
                mid.push(Interval(elem_last + 1, last - 1, new));
            }
        }
    } else if first + 1 < last {
        // no middle elements: fill the hole between the first and last elements
        let new = init_aggregation_logic_term(agg_f, cst.clone());
        if first + 2 == last {
            res.push(Point(first + 1, new));
        } else {
            res.push(Interval(first + 1, last - 1, new));
        }
    }

    //println!("      Before mid {:?}", mid);
    res.extend(mid);
    //println!("      Before tail {:?}", tail);
    res.extend(tail);
    //println!("      Before exit {:?}", res);
    res
}

fn merge_one(
    sats: &mut Vec<AggrInterval>,
    cst: Constant,
    r: TransmissionRange,
    agg_f: AggFunc,
) -> Vec<AggrInterval> {
    //println!("  Single");
    let mut res = Vec::with_capacity(2);
    let elem = sats.remove(0);
    match r {
        Single(val) => match elem {
            Point(a, mut agg) => {
                agg.add_cst(cst.clone());
                res.push(Point(a, agg));
            }
            Interval(a, b, mut agg) => {
                if a + 1 == b {
                    let old = agg.clone();
                    agg.add_cst(cst.clone());
                    if old.eq(&agg) {
                        res.push(Interval(a, b, agg));
                    } else {
                        if val == a {
                            res.push(Point(a, agg));
                            res.push(Point(b, old));
                        } else {
                            res.push(Point(a, old));
                            res.push(Point(b, agg));
                        }
                    }
                } else {
                    let old = agg.clone();
                    agg.add_cst(cst.clone());
                    if old.eq(&agg) {
                        res.push(Interval(a, b, agg));
                    } else {
                        if val == a {
                            res.push(Point(a, agg));
                            res.push(Interval(a + 1, b, old));
                        } else if val == b {
                            res.push(Interval(a, b - 1, old));
                            res.push(Point(b, agg));
                        } else {
                            if a + 1 == val && val + 1 == b {
                                res.push(Point(a, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Point(b, old));
                            } else if val + 1 == b {
                                res.push(Interval(a, val - 1, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Point(b, old));
                            } else if a + 1 == val {
                                res.push(Point(a, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Interval(val + 1, b, old));
                            } else {
                                res.push(Interval(a, val - 1, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Interval(val + 1, b, old));
                            }
                        }
                    }
                }
            }
        },
        Multiple(start, end) => {
            match elem {
                Point(a, mut agg) => {
                    // Timepoints in [start, end] other than `a` had no data before this
                    // insert, so they get a fresh aggregate from `cst`; adjacent equal
                    // aggregates are merged by combine_adjacent_from afterwards.
                    agg.add_cst(cst.clone());
                    if start < a {
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        if start + 1 == a {
                            res.push(Point(start, new));
                        } else {
                            res.push(Interval(start, a - 1, new));
                        }
                    }
                    res.push(Point(a, agg));
                    if a < end {
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        if a + 1 == end {
                            res.push(Point(end, new));
                        } else {
                            res.push(Interval(a + 1, end, new));
                        }
                    }
                }
                Interval(a, b, mut agg) => {
                    //println!("  Interval Interval {:?}   <=>   {:?}", (start, end), (a,b));
                    if start == a && end == b {
                        agg.add_cst(cst.clone());
                        res.push(Interval(start, end, agg));
                    } else if start < a && b < end {
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        agg.add_cst(cst.clone());
                        if agg.eq(&new) {
                            res.push(Interval(start, end, agg));
                        } else {
                            let prefix = if start + 1 == a {
                                Point(start, new.clone())
                            } else {
                                Interval(start, a - 1, new.clone())
                            };
                            res.push(prefix);

                            res.push(Interval(a, b, agg));

                            let post_fix = if b + 1 == end {
                                Point(end, new)
                            } else {
                                Interval(b + 1, end, new)
                            };
                            res.push(post_fix);
                        }
                    } else if a < start && end < b {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if agg.eq(&old) {
                            res.push(Interval(a, b, old));
                        } else {
                            let prefix = if a + 1 == start {
                                Point(a, old.clone())
                            } else {
                                Interval(a, start - 1, old.clone())
                            };
                            res.push(prefix);

                            res.push(Interval(start, end, agg));

                            let post_fix = if end + 1 == b {
                                Point(b, old)
                            } else {
                                Interval(end + 1, b, old)
                            };
                            res.push(post_fix);
                        }
                    } else if start == a && end > b {
                        agg.add_cst(cst.clone());
                        let new = init_aggregation_logic_term(agg_f, cst);
                        if agg.eq(&new) {
                            res.push(Interval(start, end, agg));
                        } else {
                            res.push(Interval(start, b, agg));
                            let prefix = if b + 1 == end {
                                Point(end, new)
                            } else {
                                Interval(b + 1, end, new)
                            };
                            res.push(prefix);
                        }
                    } else if start == a && end < b {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if old.eq(&agg) {
                            res.push(Interval(start, b, agg));
                        } else {
                            res.push(Interval(start, end, agg));
                            let prefix = if end + 1 == b {
                                Point(b, old)
                            } else {
                                Interval(end + 1, b, old)
                            };
                            res.push(prefix);
                        }
                    } else if start < a && b == end {
                        //println!(" ---1");
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        agg.add_cst(cst);
                        if new.eq(&agg) {
                            res.push(Interval(start, end, agg));
                        } else {
                            let prefix = if start + 1 == a {
                                Point(start, new)
                            } else {
                                Interval(start, a - 1, new)
                            };
                            res.push(prefix);

                            res.push(Interval(a, end, agg));
                        }
                    } else if a < start && b == end {
                        let old = agg.clone();
                        agg.add_cst(cst);
                        if old.eq(&agg) {
                            res.push(Interval(a, end, agg));
                        } else {
                            let prefix = if a + 1 == start {
                                Point(a, old)
                            } else {
                                Interval(a, start - 1, old)
                            };
                            res.push(prefix);
                            res.push(Interval(start, end, agg));
                        }
                    } else if start < a && end < b && a <= end {
                        //println!(" ---3");
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        let old = agg.clone();
                        agg.add_cst(cst);

                        let new_agg_eq = new.eq(&agg);
                        let agg_old_eq = agg.eq(&old);

                        if new_agg_eq && agg_old_eq {
                            res.push(Interval(start, b, agg));
                        } else if new_agg_eq {
                            res.push(Interval(start, end, agg));
                            let postfix = if end + 1 == b {
                                Point(b, old)
                            } else {
                                Interval(end + 1, b, old)
                            };
                            res.push(postfix);
                        } else if agg_old_eq {
                            let prefix = if start + 1 == a {
                                Point(start, new)
                            } else {
                                Interval(start, a - 1, new)
                            };
                            res.push(prefix);
                            res.push(Interval(a, b, old));
                        } else {
                            let prefix = if start + 1 == a {
                                Point(start, new)
                            } else {
                                Interval(start, a - 1, new)
                            };
                            res.push(prefix);

                            let middle = if a == end {
                                Point(end, agg)
                            } else {
                                Interval(a, end, agg)
                            };
                            res.push(middle);

                            let postfix = if end + 1 == b {
                                Point(b, old)
                            } else {
                                Interval(end + 1, b, old)
                            };
                            res.push(postfix);
                        }
                    } else {
                        //if a < start && b < end && start <= b {
                        let old = agg.clone();
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        agg.add_cst(cst);

                        let old_agg_eq = old.eq(&agg);
                        let agg_new_eq = agg.eq(&new);

                        if agg_new_eq && old_agg_eq {
                            res.push(Interval(a, end, agg));
                        } else if old_agg_eq {
                            res.push(Interval(a, b, agg));

                            let postfix = if b + 1 == end {
                                Point(end, new)
                            } else {
                                Interval(b + 1, end, new)
                            };
                            res.push(postfix);
                        } else if agg_new_eq {
                            let prefix = if a + 1 == start {
                                Point(a, old)
                            } else {
                                Interval(a, start - 1, old)
                            };
                            res.push(prefix);
                            res.push(Interval(start, end, new));
                        } else {
                            let prefix = if a + 1 == start {
                                Point(a, old)
                            } else {
                                Interval(a, start - 1, old)
                            };
                            res.push(prefix);

                            let middle = if start == b {
                                Point(b, agg)
                            } else {
                                Interval(start, b, agg)
                            };
                            res.push(middle);

                            let postfix = if b + 1 == end {
                                Point(end, new)
                            } else {
                                Interval(b + 1, end, new)
                            };
                            res.push(postfix);
                        }
                    }
                }
            }
        }
    }
    //println!("Res after {:?}", res);
    res
}

enum InnerPosition {
    Start,
    Index(usize),
    Insert(usize),
    End,
}

fn find_relevant_interval(tmp: &Vec<AggrInterval>, range: TransmissionRange) -> Position {
    pub fn _binary_search_interval(
        tmp: &Vec<AggrInterval>,
        range: TransmissionRange,
    ) -> InnerPosition {
        if tmp.is_empty() {
            return InnerPosition::Start;
        }

        let mut left = 0;
        let mut right = tmp.len();
        while left < right {
            let mid = left + (right - left) / 2;
            let comp = compare(&tmp[mid], &range);
            if comp == 0 {
                return InnerPosition::Index(mid);
            } else if comp == 1 {
                left = mid + 1
            } else {
                right = mid
            }
        }

        // Determine which case we have
        if left == 0 {
            InnerPosition::Start
        } else if left == tmp.len() {
            InnerPosition::End
        } else {
            // Check if we're between -1 and 1
            let prev_cmp = compare(&tmp[left - 1], &range);
            let next_cmp = if left < tmp.len() {
                compare(&tmp[left], &range)
            } else {
                1
            };
            if prev_cmp == -1 && next_cmp == 1 {
                InnerPosition::Insert(left)
            } else {
                InnerPosition::Insert(left)
            }
        }
    }

    match _binary_search_interval(tmp, range.clone()) {
        InnerPosition::Start => Position::Start,
        InnerPosition::Index(ind) => {
            let mut lower = ind;
            if ind > 0 {
                let mut running_index = ind - 1;
                loop {
                    if let Some(elem) = tmp.get(running_index) {
                        if compare(elem, &range) == 0 {
                            lower = running_index;
                            if running_index > 0 {
                                running_index -= 1;
                            } else {
                                break;
                            }
                        } else {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }

            let mut upper = ind;
            let mut running_index = ind + 1;
            loop {
                if let Some(elem) = tmp.get(running_index) {
                    if compare(elem, &range) == 0 {
                        upper = running_index;
                        running_index += 1;
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }

            Position::Inside(lower, upper)
        }
        InnerPosition::Insert(ind) => Position::Insert(ind),
        InnerPosition::End => Position::End,
    }
}

fn compare(interval: &AggrInterval, range: &TransmissionRange) -> i8 {
    match interval {
        Point(a, _) => match range {
            Single(time_point) => {
                if time_point < a {
                    -1
                } else if time_point > a {
                    1
                } else {
                    0
                }
            }
            Multiple(start, end) => {
                if a < start {
                    1
                } else if end < a {
                    -1
                } else {
                    0
                }
            }
        },
        Interval(a, b, _) => match range {
            Single(time_point) => {
                if time_point < a {
                    -1
                } else if b < time_point {
                    1
                } else {
                    0
                }
            }
            Multiple(start, end) => {
                if b < start {
                    1
                } else if end < a {
                    -1
                } else {
                    0
                }
            }
        },
    }
}

#[cfg(test)]
mod test {
    use itertools::Itertools;
    use crate::core::run::Run;
    use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::{AggrInterval, GroupAggregationSeqs};
    use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrInterval::{Interval, Point};
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::parser::formula_syntax_tree::Constant::{Flt, Int};
    use crate::parser::formula_syntax_tree::DecimalOrInf;
    use crate::parser::formula_syntax_tree::Decimal;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::TransmissionType;
    use crate::operators::data_structures::types::CleanUp;

    #[allow(unused)]
    fn debug_result(v: &mut Vec<AggrInterval>) -> Vec<TransmissionType> {
        v.iter_mut()
            .map(|a| match a {
                Point(a, b) => (vec![b.extract()], vec![Single(*a)]),
                Interval(a, b, c) => (vec![c.extract()], vec![Multiple(*a, *b)]),
            })
            .collect()
    }

    #[test]
    fn insert_test() {
        let correct = vec![
            (vec![Int(15)], vec![Multiple(3, 4)]),
            (vec![Int(35)], vec![Single(5)]),
            (vec![Int(15)], vec![Multiple(6, 9)]),
            (vec![Int(30)], vec![Multiple(15, 19)]),
            (vec![Int(45)], vec![Multiple(20, 22)]),
            (vec![Int(15)], vec![Multiple(23, 24)]),
        ];

        let vals = vec![
            (Int(10), vec![3..10usize, 20..25]),
            (Int(5), vec![3..10, 20..25]),
            (Int(20), vec![5..6]),
            (Int(30), vec![15..23]),
        ];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
            for (val, ranges) in settings {
                //println!("\n Insert {:?} => {:?}\n   Before {:?}", val, ranges, debug_result(&mut aggreg.sats));
                aggreg.insert(val.clone(), ranges.clone());
                //println!("  After {:?}\n", debug_result(&mut aggreg.sats));
            }
            assert_eq!(correct, debug_result(&mut aggreg.sats));
            i += 1;
        }
    }

    #[test]
    fn insert_test1() {
        let correct = vec![
            (vec![Int(15)], vec![Multiple(3, 4)]),
            (vec![Int(35)], vec![Single(5)]),
            (vec![Int(15)], vec![Multiple(6, 9)]),
            (vec![Int(100)], vec![Single(13)]),
            (vec![Int(30)], vec![Multiple(15, 19)]),
            (vec![Int(45)], vec![Multiple(20, 22)]),
            (vec![Int(15)], vec![Multiple(23, 24)]),
        ];

        let vals = vec![
            (Int(10), vec![3..10usize, 20..25]),
            (Int(5), vec![3..10, 20..25]),
            (Int(20), vec![5..6]),
            (Int(100), vec![13..14]),
            (Int(30), vec![15..23]),
        ];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
            for (val, ranges) in settings {
                //println!("\n Insert {:?} => {:?}\n   Before {:?}", val, ranges, debug_result(&mut aggreg.sats));
                aggreg.insert(val.clone(), ranges.clone());
                //println!("  After {:?}\n", debug_result(&mut aggreg.sats));
            }
            assert_eq!(correct, debug_result(&mut aggreg.sats));
            i += 1;
        }
    }

    #[test]
    fn insert_test2() {
        let correct = vec![(vec![Int(0)], vec![Multiple(3, 24)])];

        let vals = vec![
            (Int(0), vec![3..10usize, 20..25]),
            (Int(0), vec![3..10, 20..25]),
            (Int(0), vec![5..6]),
            (Int(0), vec![10..23]),
        ];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = GroupAggregationSeqs::init(AggFunc::Min);
            for (val, ranges) in settings {
                //println!("\n Insert {:?} => {:?}\n   Before {:?}", val, ranges, debug_result(&mut aggreg.sats));
                aggreg.insert(val.clone(), ranges.clone());
                //println!("  After {:?}\n", debug_result(&mut aggreg.sats));
            }
            assert_eq!(correct, debug_result(&mut aggreg.sats));
            i += 1;
        }
    }

    #[test]
    fn merge_multiple_misaligned_first_and_gap() {
        // Reg: merge_multiple used to drop the covered part of a misaligned first
        // element and never filled the hole between two overlapped elements.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(1), vec![0..6usize]);
        aggreg.insert(Int(1), vec![8..9]);
        aggreg.insert(Int(2), vec![3..9]);

        let correct = vec![
            (vec![Int(1)], vec![Multiple(0, 2)]),
            (vec![Int(3)], vec![Multiple(3, 5)]),
            (vec![Int(2)], vec![Multiple(6, 7)]),
            (vec![Int(3)], vec![Single(8)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    #[test]
    fn merge_multiple_gaps_around_middle_elements() {
        // Reg: gap fills between/around middle elements underflowed, were emitted out
        // of order, and the gaps next to the first/last element were never filled.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(1), vec![0..1usize]);
        aggreg.insert(Int(1), vec![3..4]);
        aggreg.insert(Int(1), vec![6..7]);
        aggreg.insert(Int(1), vec![9..10]);
        aggreg.insert(Int(2), vec![0..10]);

        let correct = vec![
            (vec![Int(3)], vec![Single(0)]),
            (vec![Int(2)], vec![Multiple(1, 2)]),
            (vec![Int(3)], vec![Single(3)]),
            (vec![Int(2)], vec![Multiple(4, 5)]),
            (vec![Int(3)], vec![Single(6)]),
            (vec![Int(2)], vec![Multiple(7, 8)]),
            (vec![Int(3)], vec![Single(9)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    #[test]
    fn merge_one_point_inside_range() {
        // Reg: fresh timepoints around an overlapped Point used to inherit the
        // point's old aggregate instead of a fresh one from the inserted value.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(20), vec![5..6usize]);
        aggreg.insert(Int(7), vec![5..7]);

        let correct = vec![
            (vec![Int(27)], vec![Single(5)]),
            (vec![Int(7)], vec![Single(6)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));

        // Mirrored: the point sits at the end of the inserted range.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(20), vec![6..7usize]);
        aggreg.insert(Int(7), vec![5..7]);

        let correct = vec![
            (vec![Int(7)], vec![Single(5)]),
            (vec![Int(27)], vec![Single(6)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    #[test]
    fn merge_one_contained_element_counts_once() {
        // Reg: an element strictly inside the inserted range got add_cst twice.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(5), vec![3..5usize]);
        aggreg.insert(Int(2), vec![1..7]);

        let correct = vec![
            (vec![Int(2)], vec![Multiple(1, 2)]),
            (vec![Int(7)], vec![Multiple(3, 4)]),
            (vec![Int(2)], vec![Multiple(5, 6)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    #[test]
    fn merge_one_prefix_of_interval() {
        // Reg: `old.eq(&old)` (always true) spread the updated aggregate over the
        // uncovered suffix of the element.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(1), vec![2..7usize]);
        aggreg.insert(Int(3), vec![2..5]);

        let correct = vec![
            (vec![Int(4)], vec![Multiple(2, 4)]),
            (vec![Int(1)], vec![Multiple(5, 6)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    #[test]
    fn med_is_a_multiset() {
        use crate::parser::formula_syntax_tree::{Constant, Decimal, DecimalOrInf};
        // Reg: MED stored values in a set, collapsing duplicates: MED{1,1,3} is 1, not 2.
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Med);
        aggreg.insert(Int(1), vec![0..1usize]);
        aggreg.insert(Int(1), vec![0..1]);
        aggreg.insert(Int(3), vec![0..1]);

        let expected_med = Constant::Flt(DecimalOrInf::Decimal(Decimal::new(1.0)));
        let correct = vec![(vec![expected_med], vec![Single(0)])];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    // Regression for the 2026-07-16 agg fixes (data/OpenBugs README Bugs 5a/6).

    // Bug 5a: an insert strictly inside an existing interval whose uncovered
    // suffix is exactly ONE tp must emit Point(b, old), not Point(end, old) --
    // the pre-fix arm wrote the stale aggregate to tp `end` (overlapping the
    // updated entry) and silently dropped it from tp `b`.
    #[test]
    fn strictly_inside_single_tp_suffix_keeps_old_at_b() {
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(1), vec![2..8usize]);
        aggreg.insert(Int(8), vec![5..7usize]);
        let correct = vec![
            (vec![Int(1)], vec![Multiple(2, 4)]),
            (vec![Int(9)], vec![Multiple(5, 6)]),
            (vec![Int(1)], vec![Single(7)]),
        ];
        assert_eq!(correct, debug_result(&mut aggreg.sats));
    }

    // Released time points are final: inserts at released ones are
    // discarded, straddling ranges are truncated, and a one-tp remainder
    // becomes Single(b) (never a degenerate Multiple(x,x)).
    #[test]
    fn released_time_points_clip_late_inserts() {
        use crate::progress::output::OutputStage;
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        aggreg.insert(Int(5), vec![1..4usize]);
        assert_eq!(aggreg.lowest_pending_tp(), Some(1));

        let mut res = OutputStage::default();
        let _ = aggreg.release(2, vec![Int(1)], &mut res);
        assert_eq!(aggreg.lowest_pending_tp(), Some(3));

        // fully below the watermark: discarded
        aggreg.insert(Int(7), vec![1..3usize]);
        assert_eq!(vec![(vec![Int(5)], vec![Single(3)])], debug_result(&mut aggreg.sats));

        // straddling: truncated to the unreleased part [3,4]
        aggreg.insert(Int(7), vec![2..5usize]);
        assert_eq!(
            vec![
                (vec![Int(12)], vec![Single(3)]),
                (vec![Int(7)], vec![Single(4)]),
            ],
            debug_result(&mut aggreg.sats)
        );

        // straddling with a ONE-tp remainder: must arrive as Single(3)
        aggreg.insert(Int(2), vec![2..4usize]);
        assert_eq!(
            vec![
                (vec![Int(14)], vec![Single(3)]),
                (vec![Int(7)], vec![Single(4)]),
            ],
            debug_result(&mut aggreg.sats)
        );
    }

    // ---- release_range: the islands-aware release ----
    //
    // `release` drains a PREFIX, which cannot express a gapped settled set: with
    // a live time-point low down, the releasable aggregates form a RANGE sitting
    // ABOVE ones that must stay parked. These pin the new drain against the old
    // one and against the parked-prefix invariant.

    fn seeded() -> GroupAggregationSeqs {
        // Distinct values per span so a mis-attributed aggregate is visible.
        let mut a = GroupAggregationSeqs::init(AggFunc::Sum);
        a.insert(Int(1), vec![0..3usize]);   // [0,2]
        a.insert(Int(10), vec![4..6usize]);  // [4,5]
        a.insert(Int(100), vec![7..8usize]); // Point(7)
        a.insert(Int(1000), vec![9..13usize]); // [9,12]
        a
    }

    /// The equivalence the whole change rests on: on a WELL-FORMED sequence,
    /// from 0 the range drain IS the prefix drain -- same emissions in the same
    /// order, same survivors, same released set. Checked at every cut point.
    ///
    /// "Well-formed" is load-bearing and is NOT a modelling convenience: an
    /// adversarial differential over 504k random insert sequences found the two
    /// diverging on sequences containing a DEGENERATE `Interval(x, x)`, which
    /// `merge_multiple` manufactures for real (see
    /// `release_range_differs_on_degenerate_spans_pre_existing_bug`).
    #[test]
    fn release_range_from_zero_matches_release_on_wellformed_sats() {
        use crate::progress::output::OutputStage;
        for up_to in 0..15usize {
            let (mut a, mut b) = (seeded(), seeded());
            let (mut ra, mut rb) = (OutputStage::default(), OutputStage::default());
            let va = a.release(up_to, vec![Int(7)], &mut ra);
            let vb = b.release_range(0, up_to, vec![Int(7)], &mut rb);
            assert_eq!(va, vb, "verdict at up_to={up_to}");
            assert_eq!(a.released, b.released, "released set at {up_to}");
            assert_eq!(
                debug_result(&mut a.sats),
                debug_result(&mut b.sats),
                "survivors at up_to={up_to}"
            );
            let key = |mut m: OutputStage| {
                let mut v: Vec<String> = m.drain().map(|e| format!("{e:?}")).collect();
                v.sort();
                v
            };
            assert_eq!(key(ra), key(rb), "emissions at up_to={up_to}");
        }
    }

    /// REGRESSION for the degenerate-span bug in `merge_multiple`, found by
    /// adversarially differentialing `release_range` against `release`: the
    /// `end < b` arm pushed `Interval(a, end, agg)` with no `a == end` guard,
    /// so ordinary overlapping inserts produced `Interval(x, x)`. That made
    /// `release` emit `Multiple(x, x)` for a single time-point, and a later
    /// insert on such a span produced an inverted `Interval(x+1, x)`.
    ///
    /// This pins BOTH halves: the span is now a `Point`, and the two drains
    /// agree on the state that used to separate them.
    #[test]
    fn merge_multiple_never_builds_a_degenerate_span() {
        use crate::progress::output::OutputStage;
        let build = || {
            let mut a = GroupAggregationSeqs::init(AggFunc::Sum);
            a.insert(Int(1), vec![0..1usize]);
            a.insert(Int(1), vec![0..3usize]);
            a.insert(Int(1), vec![0..2usize]);
            a
        };
        // was [Point(0), Interval(1,1), Point(2)]
        assert_eq!(
            vec![
                (vec![Int(3)], vec![Single(0)]),
                (vec![Int(2)], vec![Single(1)]),
                (vec![Int(1)], vec![Single(2)]),
            ],
            debug_result(&mut build().sats)
        );

        // and the drains now agree at every cut point on that state
        let fmt = |mut m: OutputStage| {
            let mut v: Vec<String> = m.drain().map(|e| format!("{e:?}")).collect();
            v.sort();
            v
        };
        for up_to in 0..4usize {
            let (mut x, mut y) = (build(), build());
            let (mut rx, mut ry) = (OutputStage::default(), OutputStage::default());
            let vx = x.release(up_to, vec![], &mut rx);
            let vy = y.release_range(0, up_to, vec![], &mut ry);
            assert_eq!(vx, vy, "verdict at {up_to}");
            assert_eq!(fmt(rx), fmt(ry), "emissions at {up_to}");
            assert_eq!(
                debug_result(&mut x.sats),
                debug_result(&mut y.sats),
                "survivors at {up_to}"
            );
        }
    }

    /// The inverted span the degenerate one used to spawn: this sequence built
    /// `Interval(10, 9)` before the fix, which `release_range` could never drain
    /// and whose `length()` underflow-panics.
    #[test]
    fn merge_one_never_builds_an_inverted_span() {
        let mut a = GroupAggregationSeqs::init(AggFunc::Sum);
        a.insert(Int(0), vec![8..11usize]);
        a.insert(Int(3), vec![3..8usize]);
        a.insert(Int(8), vec![9..14usize]);
        a.insert(Int(7), vec![7..10usize]);
        a.insert(Int(4), vec![9..10usize]);
        for w in a.sats.windows(2) {
            assert!(w[0].upper() < w[1].lower(), "unsorted/overlapping: {:?}", a.sats);
        }
        for e in a.sats.iter() {
            assert!(e.lower() <= e.upper(), "inverted span: {e:?}");
        }
    }

    /// The point of the method: aggregates BELOW the window stay parked while
    /// ones inside it are released. `release` cannot do this at all.
    #[test]
    fn release_range_leaves_the_prefix_parked() {
        use crate::progress::output::OutputStage;
        let mut a = seeded();
        let mut res = OutputStage::default();
        assert_eq!(CleanUp::Keep, a.release_range(4, 8, vec![Int(7)], &mut res));
        // [0,2] is still parked, and so is [9,12].
        assert_eq!(a.lowest_pending_tp(), Some(0));
        let mut got: Vec<String> = res.drain().map(|e| format!("{e:?}")).collect();
        got.sort();
        let mut want: Vec<String> = vec![
            (vec![Int(10), Int(7)], vec![Multiple(4, 5)]),
            (vec![Int(100), Int(7)], vec![Single(7)]),
        ]
        .into_iter()
        .map(|e| format!("{e:?}"))
        .collect();
        want.sort();
        assert_eq!(want, got);
    }

    /// A window cutting through an aggregate keeps BOTH remainders, carrying the
    /// same value, and emits only the middle.
    #[test]
    fn release_range_splits_at_both_ends() {
        use crate::progress::output::OutputStage;
        let mut a = GroupAggregationSeqs::init(AggFunc::Sum);
        a.insert(Int(3), vec![0..10usize]); // [0,9]
        let mut res = OutputStage::default();
        assert_eq!(CleanUp::Keep, a.release_range(4, 6, vec![], &mut res));
        assert_eq!(
            vec![format!("{:?}", (vec![Int(3)], vec![Multiple(4, 6)]))],
            res.drain().map(|e| format!("{e:?}")).collect::<Vec<String>>()
        );
        assert_eq!(
            vec![
                (vec![Int(3)], vec![Multiple(0, 3)]),
                (vec![Int(3)], vec![Multiple(7, 9)]),
            ],
            debug_result(&mut a.sats)
        );
    }

    /// The released set means "every time point in it is emitted", and late
    /// inserts there are DISCARDED. A range release that leaves a prefix parked
    /// has not earned that claim for the prefix; recording it would silently
    /// drop legitimate late data for the still-parked time points.
    #[test]
    fn release_range_does_not_claim_a_parked_prefix_as_released() {
        use crate::progress::output::OutputStage;
        let mut a = seeded();
        let mut res = OutputStage::default();
        let _ = a.release_range(4, 8, vec![], &mut res);
        assert_eq!(a.released.as_slice(), [Run::new(4, 8)], "only the released WINDOW is claimed");

        // and a late insert into that prefix must still be accepted
        a.insert(Int(5), vec![1..2usize]);
        assert_eq!(a.lowest_pending_tp(), Some(0));

        // once the prefix goes, the claim is earned
        let mut res2 = OutputStage::default();
        let _ = a.release_range(0, 8, vec![], &mut res2);
        assert_eq!(a.released.as_slice(), [Run::new(0, 8)], "the whole prefix is now released");
    }

    /// The over-claim this method must never make: a group with nothing parked
    /// below the window would pass a "is anything parked below?" test trivially,
    /// so recording the window as released would discard the legitimate low
    /// time-point that arrives once the live island clears.
    #[test]
    fn release_range_never_claims_an_unemitted_prefix() {
        use crate::progress::output::OutputStage;
        let mut a = GroupAggregationSeqs::init(AggFunc::Sum);
        a.insert(Int(100), vec![20..21usize]);
        let mut res = OutputStage::default();
        let _ = a.release_range(5, 10, vec![], &mut res);
        assert!(res.is_empty(), "nothing was in [5,10]");
        assert_eq!(a.released.as_slice(), [Run::new(5, 10)], "the settled WINDOW is claimed, the prefix is not");

        // the late arrival must survive
        a.insert(Int(7), vec![3..4usize]);
        assert_eq!(a.lowest_pending_tp(), Some(3));
    }

    /// An empty window is a no-op, and in particular records nothing as
    /// released.
    #[test]
    fn release_range_empty_window_is_a_no_op() {
        use crate::progress::output::OutputStage;
        let mut a = seeded();
        let before = debug_result(&mut a.sats);
        let mut res = OutputStage::default();
        assert_eq!(CleanUp::Keep, a.release_range(6, 5, vec![], &mut res));
        assert!(res.is_empty());
        assert!(a.released.is_empty(), "an empty window records nothing");
        assert_eq!(before, debug_result(&mut a.sats));
    }

    /// Draining the last survivor reports CleanUp, as `release` does.
    #[test]
    fn release_range_reports_cleanup_when_emptied() {
        use crate::progress::output::OutputStage;
        let mut a = GroupAggregationSeqs::init(AggFunc::Sum);
        a.insert(Int(1), vec![3..5usize]);
        let mut res = OutputStage::default();
        assert_eq!(CleanUp::CleanUp, a.release_range(0, 9, vec![], &mut res));
    }

    // Bug 6 support: the capability clamp reads the lowest parked position.
    #[test]
    fn lowest_pending_tp_tracks_first_position() {
        let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
        assert_eq!(aggreg.lowest_pending_tp(), None);
        aggreg.insert(Int(3), vec![7..9usize]);
        aggreg.insert(Int(3), vec![2..3usize]);
        assert_eq!(aggreg.lowest_pending_tp(), Some(2));
    }

    // ---- Wave 3 / PO-3: fold-order invariance of the aggregators ----
    //
    // The expiry agenda visits keys in its (slot, key) order rather than
    // hashbrown order, and in the AGG operators many keys fold into ONE
    // GroupAggregationSeqs, so the agenda permutes insert() calls into a shared
    // accumulator. These tests pin exactly which aggregators tolerate that.

    /// Cnt/Min/Max/Med and Sum over Int are exactly permutation-invariant, so
    /// the agenda's hot (reordering) arm is admissible for them.
    #[test]
    fn agg_fold_is_permutation_invariant_for_commuting_aggregators() {
        let vals = vec![
            (Int(10), vec![3..10usize, 20..25]),
            (Int(5), vec![3..10, 20..25]),
            (Int(20), vec![5..6]),
            (Int(100), vec![13..14]),
        ];
        for agg_f in [
            AggFunc::Cnt,
            AggFunc::Min,
            AggFunc::Max,
            AggFunc::Med,
            AggFunc::Sum,
            AggFunc::Avg,
        ] {
            let mut baseline: Option<Vec<TransmissionType>> = None;
            for settings in vals.iter().permutations(vals.len()) {
                let mut aggreg = GroupAggregationSeqs::init(agg_f);
                for (val, ranges) in settings {
                    aggreg.insert(val.clone(), ranges.clone());
                }
                let got = debug_result(&mut aggreg.sats);
                match &baseline {
                    None => baseline = Some(got),
                    Some(exp) => assert_eq!(
                        *exp, got,
                        "{:?} must be permutation-invariant over Int inputs",
                        agg_f
                    ),
                }
            }
        }
    }

    /// The negative twin: Sum/Avg accumulate in SumAcc::Flt(f64) as soon as any
    /// Flt appears, and f64 addition is not associative, so permuting the fold
    /// CAN change the result. This is the whole reason the agg agenda routes
    /// Sum/Avg to the order-preserving filtered-full arm (`reorder_safe`). If
    /// this test ever starts passing trivially (all permutations agreeing),
    /// re-derive PO-3 before widening reorder_safe.
    #[test]
    fn float_sum_fold_is_order_sensitive() {
        let f = |x: f64| Flt(DecimalOrInf::Decimal(Decimal::new(x)));
        // Classic non-associative triple: (big + -big) + small != big + (-big + small)
        let vals = vec![
            (f(1e16), vec![3..4usize]),
            (f(-1e16), vec![3..4]),
            (f(1.0), vec![3..4]),
        ];
        let mut seen = std::collections::HashSet::new();
        for settings in vals.iter().permutations(vals.len()) {
            let mut aggreg = GroupAggregationSeqs::init(AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges.clone());
            }
            seen.insert(format!("{:?}", debug_result(&mut aggreg.sats)));
        }
        assert!(
            seen.len() > 1,
            "float SUM folds agreed across permutations; if the accumulator \
             became order-invariant, reorder_safe may be widened -- but only \
             after re-deriving PO-3"
        );
    }

    // ---- insert_unmerged / merge_pending: one merge per group per step ----
    //
    // once_agg's time walk inserts every key's term with `insert_unmerged` and merges each
    // touched group once afterwards, and every release merges pending changes first. These
    // pin that the deferred merge leaves exactly what the per-insert merge leaves.

    fn fmt_results(mut m: crate::progress::output::OutputStage) -> Vec<String> {
        let mut v: Vec<String> = m.drain().map(|e| format!("{e:?}")).collect();
        v.sort();
        v
    }

    /// The fixtures of `insert_test`, `insert_test1` and `insert_test2` in every order,
    /// inserted without merging and merged once: the same sequence as the per-insert merge.
    #[test]
    fn insert_unmerged_then_merge_pending_matches_insert() {
        let cases = vec![
            (
                AggFunc::Sum,
                vec![
                    (Int(10), vec![3..10usize, 20..25]),
                    (Int(5), vec![3..10, 20..25]),
                    (Int(20), vec![5..6]),
                    (Int(30), vec![15..23]),
                ],
            ),
            (
                AggFunc::Sum,
                vec![
                    (Int(10), vec![3..10usize, 20..25]),
                    (Int(5), vec![3..10, 20..25]),
                    (Int(20), vec![5..6]),
                    (Int(100), vec![13..14]),
                    (Int(30), vec![15..23]),
                ],
            ),
            (
                AggFunc::Min,
                vec![
                    (Int(0), vec![3..10usize, 20..25]),
                    (Int(0), vec![3..10, 20..25]),
                    (Int(0), vec![5..6]),
                    (Int(0), vec![10..23]),
                ],
            ),
        ];
        for (agg_f, vals) in cases {
            for settings in vals.iter().permutations(vals.len()) {
                let mut merged = GroupAggregationSeqs::init(agg_f);
                let mut deferred = GroupAggregationSeqs::init(agg_f);
                for (val, ranges) in settings {
                    merged.insert(val.clone(), ranges.clone());
                    deferred.insert_unmerged(val.clone(), ranges.clone());
                }
                deferred.merge_pending();
                assert!(deferred.unmerged_from.is_none());
                assert_eq!(debug_result(&mut merged.sats), debug_result(&mut deferred.sats));
            }
        }
    }

    /// `insert_unmerged` reports only the step from merged to unmerged, so a caller lists a
    /// group once per walk. An insert that the released set clips away entirely changes
    /// nothing and reports nothing; one a released island splits still inserts its ends.
    #[test]
    fn insert_unmerged_reports_a_group_once() {
        use crate::progress::output::OutputStage;
        let mut a = GroupAggregationSeqs::init(AggFunc::Cnt);
        assert!(a.insert_unmerged(Int(1), vec![0..4usize]));
        assert!(!a.insert_unmerged(Int(1), vec![2..6usize]), "already unmerged");
        a.merge_pending();
        let mut res = OutputStage::default();
        let _ = a.release_range(10, 12, vec![], &mut res);
        assert!(!a.insert_unmerged(Int(1), vec![10..13usize]), "fully released");
        assert!(a.unmerged_from.is_none());
        assert!(a.insert_unmerged(Int(1), vec![9..14usize]), "the unreleased ends 9 and 13");
        a.merge_pending();
        assert_eq!(
            vec![
                (vec![Int(1)], vec![Multiple(0, 1)]),
                (vec![Int(2)], vec![Multiple(2, 3)]),
                (vec![Int(1)], vec![Multiple(4, 5)]),
                (vec![Int(1)], vec![Single(9)]),
                (vec![Int(1)], vec![Single(13)]),
            ],
            debug_result(&mut a.sats)
        );
    }

    /// The release side: `release_range` on a group with unmerged inserts emits, keeps and
    /// records exactly what it does after the per-insert merge, for every window. The
    /// fixture leaves equal adjacent spans unmerged (counts 1 on [0,2] and [3,3]), which a
    /// window cutting through them would otherwise keep as two remainders.
    #[test]
    fn insert_unmerged_then_release_range_matches_merged_path() {
        use crate::progress::output::OutputStage;
        let inserts = vec![
            (Int(1), vec![0..3usize]),
            (Int(1), vec![3..6usize]),
            (Int(2), vec![4..9usize]),
            (Int(2), vec![9..12usize]),
            (Int(5), vec![7..8usize]),
        ];
        for agg_f in [
            AggFunc::Cnt,
            AggFunc::Sum,
            AggFunc::Min,
            AggFunc::Max,
            AggFunc::Med,
            AggFunc::Avg,
        ] {
            for from in 0..13usize {
                for up_to in from.saturating_sub(1)..13 {
                    let mut merged = GroupAggregationSeqs::init(agg_f);
                    let mut deferred = GroupAggregationSeqs::init(agg_f);
                    for (val, ranges) in inserts.iter() {
                        merged.insert(val.clone(), ranges.clone());
                        deferred.insert_unmerged(val.clone(), ranges.clone());
                    }
                    let (mut rm, mut rd) = (OutputStage::default(), OutputStage::default());
                    let vm = merged.release_range(from, up_to, vec![Int(7)], &mut rm);
                    let vd = deferred.release_range(from, up_to, vec![Int(7)], &mut rd);
                    let at = format!("{agg_f:?} [{from}, {up_to}]");
                    assert_eq!(vm, vd, "verdict at {at}");
                    assert_eq!(fmt_results(rm), fmt_results(rd), "emissions at {at}");
                    assert_eq!(merged.released, deferred.released, "released set at {at}");
                    assert!(deferred.unmerged_from.is_none(), "merged at {at}");
                    assert_eq!(
                        debug_result(&mut merged.sats),
                        debug_result(&mut deferred.sats),
                        "survivors at {at}"
                    );
                }
            }
        }
    }

    /// Random insert and release sequences over the six aggregation functions. One group
    /// merges after every insert, the other inserts with `insert_unmerged` and merges only at
    /// random points and through the releases. After every operation both emit the same
    /// verdicts, and these equal a per-time-point model (each tp's multiset of terms, minus
    /// the released set). After every merge the sequence is canonical: sorted, no inverted
    /// span, and no two adjacent spans with equal aggregates, so a merge from index 0 would
    /// change nothing.
    #[test]
    fn insert_unmerged_random_differential() {
        use crate::progress::output::OutputStage;
        use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic_term;
        use super::aggregate;
        use std::collections::{BTreeMap, BTreeSet};

        // xorshift64*: deterministic, no seed from the environment.
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut rand = move |n: usize| -> usize {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            ((state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) % n as u64) as usize
        };

        fn model_value(agg_f: AggFunc, terms: &[i64]) -> String {
            let mut agg = init_aggregation_logic_term(agg_f, Int(terms[0]));
            for t in &terms[1..] {
                agg.add_cst(Int(*t));
            }
            format!("{:?}", agg.extract())
        }
        fn pairs(mut res: OutputStage) -> Vec<(usize, String)> {
            let mut out = Vec::new();
            for (val, ranges) in res.drain() {
                for r in ranges {
                    for tp in r.start()..=r.end() {
                        out.push((tp, format!("{:?}", val[0])));
                    }
                }
            }
            out.sort();
            out
        }
        fn model_release(
            agg_f: AggFunc,
            model: &mut BTreeMap<usize, Vec<i64>>,
            released: &mut BTreeSet<usize>,
            from: usize,
            up_to: usize,
            mark: bool,
        ) -> Vec<(usize, String)> {
            let tps: Vec<usize> = model.range(from..=up_to).map(|(tp, _)| *tp).collect();
            let out = tps
                .into_iter()
                .map(|tp| (tp, model_value(agg_f, &model.remove(&tp).unwrap())))
                .collect();
            if mark {
                released.extend(from..=up_to);
            }
            out
        }
        fn check_canonical(a: &GroupAggregationSeqs, model: &BTreeMap<usize, Vec<i64>>, agg_f: AggFunc, at: &str) {
            assert!(a.unmerged_from.is_none(), "{at}: merged");
            for w in a.sats.windows(2) {
                assert!(w[0].upper() < w[1].lower(), "{at}: unsorted {:?}", a.sats);
                assert!(
                    !(w[0].upper() + 1 == w[1].lower() && aggregate(&w[0]) == aggregate(&w[1])),
                    "{at}: equal adjacent spans left unmerged {:?}",
                    a.sats
                );
            }
            let mut got = Vec::new();
            for e in a.sats.iter() {
                assert!(e.lower() <= e.upper(), "{at}: inverted span {e:?}");
                let value = format!("{:?}", aggregate(e).clone().extract());
                for tp in e.lower()..=e.upper() {
                    got.push((tp, value.clone()));
                }
            }
            let want: Vec<(usize, String)> =
                model.iter().map(|(tp, terms)| (*tp, model_value(agg_f, terms))).collect();
            assert_eq!(want, got, "{at}: parked aggregates");
        }

        for agg_f in [
            AggFunc::Cnt,
            AggFunc::Sum,
            AggFunc::Min,
            AggFunc::Max,
            AggFunc::Med,
            AggFunc::Avg,
        ] {
            for run in 0..300 {
                let mut merged = GroupAggregationSeqs::init(agg_f);
                let mut deferred = GroupAggregationSeqs::init(agg_f);
                let mut model: BTreeMap<usize, Vec<i64>> = BTreeMap::new();
                let mut released: BTreeSet<usize> = BTreeSet::new();
                for step in 0..40 {
                    let at = format!("{agg_f:?} run {run} step {step}");
                    let (mut rm, mut rd) = (OutputStage::default(), OutputStage::default());
                    let want = match rand(20) {
                        0..=11 => {
                            // one or two sorted, disjoint ranges; few distinct terms, so
                            // equal adjacent aggregates are common
                            let term = rand(3) as i64;
                            let lo = rand(24);
                            let hi = lo + rand(5);
                            let mut ranges = vec![lo..hi + 1];
                            if rand(2) == 0 {
                                let lo2 = hi + 1 + rand(3);
                                ranges.push(lo2..lo2 + 1 + rand(5));
                            }
                            for r in ranges.iter() {
                                for tp in r.clone() {
                                    if !released.contains(&tp) {
                                        model.entry(tp).or_default().push(term);
                                    }
                                }
                            }
                            merged.insert(Int(term), ranges.clone());
                            deferred.insert_unmerged(Int(term), ranges);
                            check_canonical(&merged, &model, agg_f, &at);
                            continue;
                        }
                        12..=13 => {
                            deferred.merge_pending();
                            check_canonical(&deferred, &model, agg_f, &at);
                            continue;
                        }
                        14..=16 => {
                            let from = rand(26);
                            let up_to = (from + rand(9)).saturating_sub(1);
                            let vm = merged.release_range(from, up_to, vec![], &mut rm);
                            let vd = deferred.release_range(from, up_to, vec![], &mut rd);
                            assert_eq!(vm, vd, "{at}: verdict");
                            if from > up_to {
                                Vec::new()
                            } else {
                                model_release(agg_f, &mut model, &mut released, from, up_to, true)
                            }
                        }
                        17..=18 => {
                            let up_to = rand(26);
                            let vm = merged.release(up_to, vec![], &mut rm);
                            let vd = deferred.release(up_to, vec![], &mut rd);
                            assert_eq!(vm, vd, "{at}: verdict");
                            model_release(agg_f, &mut model, &mut released, 0, up_to, true)
                        }
                        _ => {
                            merged.release_all(vec![], &mut rm);
                            deferred.release_all(vec![], &mut rd);
                            model_release(agg_f, &mut model, &mut released, 0, usize::MAX, false)
                        }
                    };
                    let got = pairs(rm);
                    assert_eq!(want, got, "{at}: emissions against the model");
                    assert_eq!(got, pairs(rd), "{at}: emissions of the deferred merge");
                    assert_eq!(merged.released, deferred.released, "{at}: released set");
                    check_canonical(&merged, &model, agg_f, &at);
                    check_canonical(&deferred, &model, agg_f, &at);
                    assert_eq!(
                        debug_result(&mut merged.sats),
                        debug_result(&mut deferred.sats),
                        "{at}: survivors"
                    );
                }
            }
        }
    }

    /// The aggregations add the term of a record in one insert, at the
    /// positions that inserting the record's betas whole emitted: every
    /// position as often as the betas one by one emitted it, maybe in other
    /// ranges, with empty and reversed ones among them, in an answer that is
    /// non-empty exactly when one of the betas' answers is. That leaves the
    /// groups that one insert per beta, of each non-empty answer, leaves.
    /// Random records into two groups under the six aggregation functions,
    /// with releases between them that drop the groups they empty, as the
    /// operators do: after every step both ways keep the same groups, with
    /// the same aggregates and released sets, and emit the same verdicts.
    #[test]
    fn one_aggregate_insert_per_record_equals_one_per_beta() {
        use crate::progress::output::OutputStage;
        use crate::operators::data_structures::runs::range_insert::emitted_multiset;
        use crate::parser::formula_syntax_tree::Constant;
        use rand::rngs::StdRng;
        use rand::seq::SliceRandom;
        use rand::{RngExt, SeedableRng};
        use std::collections::BTreeMap;
        use std::ops::Range;

        type Groups = BTreeMap<i64, GroupAggregationSeqs>;

        // An aggregation's insert: a non-empty answer files its group.
        fn insert(groups: &mut Groups, group: i64, agg_f: AggFunc, term: &Constant, vals: Vec<Range<usize>>) {
            if !vals.is_empty() {
                groups.entry(group).or_insert(GroupAggregationSeqs::init(agg_f)).insert(term.clone(), vals);
            }
        }

        // A range without a position: empty or reversed.
        fn no_position(rng: &mut StdRng) -> Range<usize> {
            let at = rng.random_range(0..16);
            at + rng.random_range(0..3)..at
        }

        // One beta's answer: nothing, or one or two ranges, most of them with
        // positions.
        fn answer(rng: &mut StdRng) -> Vec<Range<usize>> {
            if rng.random_bool(0.25) {
                return Vec::new();
            }
            (0..rng.random_range(1..=2))
                .map(|_| {
                    if rng.random_bool(0.7) {
                        let lo = rng.random_range(0..16);
                        lo..lo + rng.random_range(1..=4)
                    } else {
                        no_position(rng)
                    }
                })
                .collect()
        }

        // The answer of the record whose betas answered `answers`: their
        // positions, as often as they emit them, each layer of that multiset
        // as its runs cut at random points, the ranges in random order and
        // ranges without a position among them; non-empty exactly when one of
        // `answers` is.
        fn whole(rng: &mut StdRng, answers: &[Vec<Range<usize>>]) -> Vec<Range<usize>> {
            if answers.iter().all(Vec::is_empty) {
                return Vec::new();
            }
            let mut left = emitted_multiset(&answers.concat());
            let mut out = Vec::new();
            while !left.is_empty() {
                let layer: Vec<usize> = left.keys().copied().collect();
                let mut lo = layer[0];
                for w in layer.windows(2) {
                    if w[1] != w[0] + 1 || rng.random_bool(0.3) {
                        out.push(lo..w[0] + 1);
                        lo = w[1];
                    }
                }
                out.push(lo..layer[layer.len() - 1] + 1);
                left.retain(|_, n| {
                    *n -= 1;
                    *n > 0
                });
            }
            out.shuffle(rng);
            if out.is_empty() || rng.random_bool(0.3) {
                let at = rng.random_range(0..=out.len());
                out.insert(at, no_position(rng));
            }
            out
        }

        for agg_f in [
            AggFunc::Cnt,
            AggFunc::Sum,
            AggFunc::Min,
            AggFunc::Max,
            AggFunc::Med,
            AggFunc::Avg,
        ] {
            for seed in 0..300 {
                let mut rng = StdRng::seed_from_u64(seed);
                let mut per_beta = Groups::new();
                let mut per_record = Groups::new();
                for step in 0..30 {
                    let at = format!("{agg_f:?} seed {seed} step {step}");
                    let (mut by_beta, mut by_record) = (OutputStage::default(), OutputStage::default());
                    match rng.random_range(0..10) {
                        0..=6 => {
                            let group = rng.random_range(0..2);
                            let term = Int(rng.random_range(0..3));
                            let answers: Vec<Vec<Range<usize>>> =
                                (0..rng.random_range(1..=4)).map(|_| answer(&mut rng)).collect();
                            let whole = whole(&mut rng, &answers);
                            for vals in answers {
                                insert(&mut per_beta, group, agg_f, &term, vals);
                            }
                            insert(&mut per_record, group, agg_f, &term, whole);
                        }
                        7 => {
                            let up_to = rng.random_range(0..18);
                            for (groups, out) in [(&mut per_beta, &mut by_beta), (&mut per_record, &mut by_record)] {
                                groups.retain(|g, a| a.release(up_to, vec![Int(*g)], out) == CleanUp::Keep);
                            }
                        }
                        _ => {
                            let from: usize = rng.random_range(0..18);
                            let up_to = (from + rng.random_range(0..6)).saturating_sub(1);
                            for (groups, out) in [(&mut per_beta, &mut by_beta), (&mut per_record, &mut by_record)] {
                                groups.retain(|g, a| a.release_range(from, up_to, vec![Int(*g)], out) == CleanUp::Keep);
                            }
                        }
                    }
                    assert_eq!(fmt_results(by_record), fmt_results(by_beta), "{at}: verdicts");
                    assert_eq!(
                        per_record.keys().collect::<Vec<_>>(),
                        per_beta.keys().collect::<Vec<_>>(),
                        "{at}: groups"
                    );
                    for (group, a) in per_beta.iter_mut() {
                        let b = per_record.get_mut(group).unwrap();
                        assert_eq!(debug_result(&mut b.sats), debug_result(&mut a.sats), "{at}: aggregates of group {group}");
                        assert_eq!(b.released, a.released, "{at}: released set of group {group}");
                    }
                }
            }
        }
    }
}
