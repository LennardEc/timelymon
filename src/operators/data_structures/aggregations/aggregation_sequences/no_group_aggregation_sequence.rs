use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::fmt::{Debug, Formatter};
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::AggrInterval::{DefaultInfInterval, DefaultInterval, DefaultPoint, Interval, Point};
use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::AggrIntervalReturn::{RInterval, RPoint};
use crate::operators::data_structures::aggregations::aggregation_types::{init_aggregation_logic_term};
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::{TransmissionRange, Valuation};
use crate::types::TransmissionRange::{Multiple, Single};

#[derive(Clone)]
enum AggrInterval {
    Point(usize, Box<dyn AggregationLogic>),
    Interval(usize, usize, Box<dyn AggregationLogic>),

    DefaultPoint(usize, Constant),
    DefaultInterval(usize, usize, Constant),
    DefaultInfInterval(usize, Constant),
}

#[derive(Debug)]
enum AggrIntervalReturn {
    RPoint(usize, Constant),
    RInterval(usize, usize, Constant),
}

impl Debug for AggrInterval {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            DefaultPoint(a, agg) => f.write_str(&*format!("DPoint({:?}, {:?})", a, agg)),
            DefaultInterval(a, b, agg) => {
                f.write_str(&*format!("DInterval({:?}, {:?}, {:?})", a, b, agg))
            }
            DefaultInfInterval(a, agg) => {
                f.write_str(&*format!("DInfInterval({:?}, {:?})", a, agg))
            }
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

#[derive(Debug)]
enum SpecialCase {
    IntervalCase,
    DefaultInterval,
    InfIntervalCase,
}

impl AggrInterval {
    pub fn lower_eq_than(&self, k: usize) -> bool {
        match self {
            Point(b, _) | DefaultPoint(b, _) | DefaultInfInterval(b, _) => *b <= k,
            DefaultInterval(a, b, _) | Interval(a, b, _) => *b <= k || *a <= k,
        }
    }
}

pub struct NoGroupAggregationSeqs {
    sats: Vec<AggrInterval>,
    aggregation_func: AggFunc,
    /// Time-points already emitted, as sorted disjoint closed ranges.
    ///
    /// This sequence is a TOTAL COVER of `[0, inf)`: every tp has a value, the
    /// default one where nothing arrived, and `binary_search_interval`,
    /// `compare` and `merge_intervals` all rely on that. So an island release
    /// must NOT punch a hole in `sats`. It emits the island's value and records
    /// the position here instead; `compact` reclaims the elements once this set
    /// closes into a prefix, which is the same drain `release` performs and the
    /// only place memory is given back.
    released: Vec<(usize, usize)>,
}

impl NoGroupAggregationSeqs {
    pub fn init(default: Constant, agg_fn: AggFunc) -> Self {
        NoGroupAggregationSeqs {
            sats: Vec::from([DefaultInfInterval(0usize, default)]),
            aggregation_func: agg_fn,
            released: Vec::new(),
        }
    }

    /// Closed bounds of an element (`usize::MAX` for the infinite tail).
    fn elem_bounds(aggr: &AggrInterval) -> (usize, usize) {
        match aggr {
            Point(a, _) | DefaultPoint(a, _) => (*a, *a),
            Interval(a, b, _) | DefaultInterval(a, b, _) => (*a, *b),
            DefaultInfInterval(a, _) => (*a, usize::MAX),
        }
    }

    fn elem_value(aggr: &AggrInterval) -> Constant {
        match aggr {
            Point(_, agg) | Interval(_, _, agg) => agg.clone().extract(),
            DefaultPoint(_, cst) | DefaultInterval(_, _, cst) | DefaultInfInterval(_, cst) => {
                cst.clone()
            }
        }
    }

    /// `[from, up_to]` minus the released set, as sorted disjoint ranges.
    fn not_yet_released(&self, from: usize, up_to: usize) -> Vec<(usize, usize)> {
        let mut out = Vec::with_capacity(1);
        let mut cursor = from;
        for &(a, b) in self.released.iter() {
            if b < cursor {
                continue;
            }
            if a > up_to {
                break;
            }
            if a > cursor {
                out.push((cursor, a - 1));
            }
            cursor = cursor.max(b.saturating_add(1));
            if cursor > up_to {
                return out;
            }
        }
        if cursor <= up_to {
            out.push((cursor, up_to));
        }
        out
    }

    fn mark_released(&mut self, from: usize, up_to: usize) {
        if from > up_to {
            return;
        }
        self.released.push((from, up_to));
        self.released.sort_unstable_by_key(|&(a, _)| a);
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(self.released.len());
        for &(a, b) in self.released.iter() {
            match merged.last_mut() {
                Some(last) if a <= last.1.saturating_add(1) => last.1 = last.1.max(b),
                _ => merged.push((a, b)),
            }
        }
        self.released = merged;
    }

    /// Drop the elements the released PREFIX has fully covered, so the cover
    /// starts at the first unreleased tp. Never emits: everything dropped here
    /// was emitted when it was released.
    fn compact(&mut self) {
        let Some(&(0, prefix_end)) = self.released.first() else {
            return;
        };
        let mut keep_from = 0usize;
        for (i, aggr) in self.sats.iter_mut().enumerate() {
            let (lo, hi) = Self::elem_bounds(aggr);
            if hi <= prefix_end {
                keep_from = i + 1;
                continue;
            }
            if lo <= prefix_end {
                let replacement = match &*aggr {
                    Interval(_, b, agg) => {
                        if prefix_end + 1 == *b {
                            Point(*b, agg.clone())
                        } else {
                            Interval(prefix_end + 1, *b, agg.clone())
                        }
                    }
                    DefaultInterval(_, b, cst) => {
                        if prefix_end + 1 == *b {
                            DefaultPoint(*b, cst.clone())
                        } else {
                            DefaultInterval(prefix_end + 1, *b, cst.clone())
                        }
                    }
                    DefaultInfInterval(_, cst) => DefaultInfInterval(prefix_end + 1, cst.clone()),
                    other => other.clone(),
                };
                *aggr = replacement;
                keep_from = i;
            }
            break;
        }
        if keep_from > 0 {
            self.sats.drain(..keep_from);
        }
        self.released.remove(0);
    }

    /// Lowest tp still owed a verdict. The operator must not downgrade its
    /// capability past this.
    pub fn lowest_pending_tp(&self) -> Option<usize> {
        let start = self.sats.first().map(|a| Self::elem_bounds(a).0)?;
        match self.released.first() {
            Some(&(0, end)) => Some(end.saturating_add(1).max(start)),
            _ => Some(start),
        }
    }

    /// Emit the aggregate over `[from, up_to]`, skipping positions already
    /// emitted. Structure-preserving: `sats` keeps its total cover.
    pub fn release_range(
        self: &mut Self,
        from: usize,
        up_to: usize,
        res: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) {
        if from > up_to {
            return;
        }
        let pending = self.not_yet_released(from, up_to);
        if pending.is_empty() {
            return;
        }
        for aggr in self.sats.iter() {
            let (lo, hi) = Self::elem_bounds(aggr);
            if hi < from || lo > up_to {
                continue;
            }
            let value = Self::elem_value(aggr);
            for &(a, b) in pending.iter() {
                let s = a.max(lo);
                let e = b.min(hi);
                if s > e {
                    continue;
                }
                let range = if s == e { Single(s) } else { Multiple(s, e) };
                transmission_ranges_to_result(vec![value.clone()], vec![range], res);
            }
        }
        self.mark_released(from, up_to);
        self.compact();
    }

    pub fn insert(self: &mut Self, cst: Constant, ranges: Vec<TransmissionRange>) {
        for range in ranges {
            let start_index = binary_search_interval(&self.sats, range.start());
            let mut upper_ind = start_index;
            let mut running_index = start_index;
            loop {
                if let Some(agt) = self.sats.get(running_index) {
                    if !agt.lower_eq_than(range.end()) {
                        break;
                    } else {
                        upper_ind = running_index;
                    }
                } else {
                    break;
                }
                if running_index + 1 >= self.sats.len() {
                    break;
                } else {
                    running_index += 1usize;
                }
            }

            let tmp = start_index..upper_ind + 1;
            if upper_ind + 1 == self.sats.len() {
                let mut merged = Vec::with_capacity(tmp.len() + 1);
                merged.append(&mut merge_intervals(
                    &mut self.sats.drain(start_index..).collect(),
                    cst.clone(),
                    range,
                    self.aggregation_func,
                ));
                self.sats.extend(merged);
            } else {
                let tail = self.sats.split_off(upper_ind + 1);
                let mut merged = Vec::with_capacity(tmp.len() + 1);
                merged.append(&mut merge_intervals(
                    &mut self.sats.drain(start_index..).collect(),
                    cst.clone(),
                    range,
                    self.aggregation_func,
                ));
                self.sats.extend(merged);
                self.sats.extend(tail);
            }
        }
    }

    pub fn release(
        self: &mut Self,
        up_to: usize,
        res: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) {
        let mut index: Option<usize> = None;
        let mut special_case: Option<SpecialCase> = None;

        for (i, aggr_inf) in self.sats.iter().enumerate() {
            match aggr_inf {
                Point(a, _) if *a <= up_to => index = Some(i),
                Point(_, _) => break,
                DefaultPoint(a, _) if *a <= up_to => index = Some(i),
                DefaultPoint(_, _) => break,

                Interval(_, b, _) if *b <= up_to => index = Some(i),
                Interval(a, b, _) if up_to < *b && up_to >= *a => {
                    index = Some(i);
                    special_case = Some(SpecialCase::IntervalCase);
                    break;
                }
                Interval(_, _, _) => break,
                DefaultInterval(_, b, _) if *b <= up_to => index = Some(i),
                DefaultInterval(a, b, _) if up_to < *b && up_to >= *a => {
                    index = Some(i);
                    special_case = Some(SpecialCase::DefaultInterval);
                    break;
                }
                DefaultInterval(_, _, _) => break,

                DefaultInfInterval(a, _) if *a <= up_to => {
                    index = Some(i);
                    special_case = Some(SpecialCase::InfIntervalCase);
                    break;
                }
                _ => (),
            }
        }

        if let Some(ind) = index {
            let mut tail = Vec::with_capacity(1);
            let tmp_range = match special_case {
                None => ..ind + 1,
                Some(SpecialCase::InfIntervalCase) => {
                    if let Some(DefaultInfInterval(a, agg)) = self.sats.get_mut(ind) {
                        let new_elem = if *a == up_to {
                            RPoint(*a, agg.clone())
                        } else {
                            RInterval(*a, up_to, agg.clone())
                        };

                        tail.push(new_elem);
                        *self.sats.get_mut(ind).unwrap() =
                            DefaultInfInterval(up_to + 1, agg.clone());
                    }
                    ..ind
                }
                Some(SpecialCase::IntervalCase) => {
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
                Some(SpecialCase::DefaultInterval) => {
                    if let Some(DefaultInterval(a, b, agg)) = self.sats.get_mut(ind) {
                        let new_elem = if *a == up_to {
                            RPoint(*a, agg.clone())
                        } else {
                            RInterval(*a, up_to, agg.clone())
                        };

                        tail.push(new_elem);
                        *self.sats.get_mut(ind).unwrap() = if up_to + 1 == *b {
                            DefaultPoint(*b, agg.clone())
                        } else {
                            DefaultInterval(up_to + 1, *b, agg.clone())
                        };
                    }
                    ..ind
                }
            };

            for aggr in self.sats.drain(tmp_range) {
                match aggr {
                    Point(a, mut agg) => {
                        transmission_ranges_to_result(vec![agg.extract()], vec![Single(a)], res);
                    }
                    Interval(a, b, mut agg) => {
                        transmission_ranges_to_result(
                            vec![agg.extract()],
                            vec![Multiple(a, b)],
                            res,
                        );
                    }
                    DefaultPoint(a, cst) => {
                        transmission_ranges_to_result(vec![cst], vec![Single(a)], res);
                    }
                    DefaultInterval(a, b, cst) => {
                        transmission_ranges_to_result(vec![cst], vec![Multiple(a, b)], res);
                    }
                    _ => {}
                }
            }

            for aggr in tail {
                match aggr {
                    RPoint(a, agg) => {
                        transmission_ranges_to_result(vec![agg], vec![Single(a)], res);
                    }
                    RInterval(a, b, agg) => {
                        transmission_ranges_to_result(vec![agg], vec![Multiple(a, b)], res);
                    }
                }
            }
        }
    }
}

fn merge_intervals(
    sats: &mut Vec<AggrInterval>,
    cst: Constant,
    r: TransmissionRange,
    agg_f: AggFunc,
) -> Vec<AggrInterval> {
    let mut res = Vec::with_capacity(sats.len() + 2);
    let (start, end) = (r.start(), r.end());

    if sats.len() > 1 {
        match sats.remove(0) {
            DefaultPoint(a, _) => {
                res.push(Point(a, init_aggregation_logic_term(agg_f, cst.clone())));
            }
            Point(a, mut agg) => {
                agg.add_cst(cst.clone());
                res.push(Point(a, agg));
            }

            Interval(a, b, mut agg) => {
                if a == start {
                    agg.add_cst(cst.clone());
                    res.push(Interval(a, b, agg));
                } else {
                    // a < start
                    if a + 1 == b {
                        res.push(Point(a, agg.clone()));
                        agg.add_cst(cst.clone());
                        res.push(Point(b, agg));
                    } else {
                        if a + 1 == start {
                            res.push(Point(a, agg.clone()));
                            agg.add_cst(cst.clone());
                            res.push(Interval(start, b, agg));
                        } else {
                            res.push(Interval(a, start - 1, agg.clone()));
                            agg.add_cst(cst.clone());
                            res.push(Interval(start, b, agg));
                        }
                    }
                }
            }
            DefaultInterval(a, b, agg) => {
                if a == start {
                    res.push(Interval(
                        a,
                        b,
                        init_aggregation_logic_term(agg_f, cst.clone()),
                    ));
                } else {
                    // a < start
                    if a + 1 == b {
                        res.push(DefaultPoint(a, agg));
                        res.push(Point(b, init_aggregation_logic_term(agg_f, cst.clone())));
                    } else {
                        if a + 1 == start {
                            res.push(DefaultPoint(a, agg));
                            res.push(Interval(
                                start,
                                b,
                                init_aggregation_logic_term(agg_f, cst.clone()),
                            ));
                        } else {
                            res.push(DefaultInterval(a, start - 1, agg));
                            res.push(Interval(
                                start,
                                b,
                                init_aggregation_logic_term(agg_f, cst.clone()),
                            ));
                        }
                    }
                }
            }
            _ => unreachable!("thought to be"),
        }

        for interval in sats.drain(..sats.len().saturating_sub(1)) {
            match interval {
                DefaultPoint(a, _) => {
                    res.push(Point(a, init_aggregation_logic_term(agg_f, cst.clone())));
                }
                Point(a, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Point(a, agg));
                }

                DefaultInterval(a, b, _) => {
                    res.push(Interval(
                        a,
                        b,
                        init_aggregation_logic_term(agg_f, cst.clone()),
                    ));
                }
                Interval(a, b, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Interval(a, b, agg));
                }
                _ => unreachable!("thought to be"),
            }
        }

        if let Some(interval) = sats.pop() {
            match interval {
                DefaultPoint(a, _) => {
                    res.push(Point(a, init_aggregation_logic_term(agg_f, cst.clone())));
                }
                Point(a, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Point(a, agg));
                }

                DefaultInterval(a, b, agg) => {
                    if end == b {
                        res.push(Interval(
                            a,
                            b,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                    } else if end + 1 == b {
                        if a + 1 == b {
                            res.push(Point(a, init_aggregation_logic_term(agg_f, cst.clone())));
                        } else {
                            res.push(Interval(
                                a,
                                end,
                                init_aggregation_logic_term(agg_f, cst.clone()),
                            ));
                        }
                        res.push(DefaultPoint(b, agg));
                    } else {
                        if end == a {
                            res.push(Point(a, init_aggregation_logic_term(agg_f, cst.clone())));
                            res.push(if a + 1 == b {
                                DefaultPoint(b, agg)
                            } else {
                                DefaultInterval(end + 1, b, agg)
                            });
                        } else {
                            // a < end && end < b
                            res.push(Interval(
                                a,
                                end,
                                init_aggregation_logic_term(agg_f, cst.clone()),
                            ));
                            res.push(DefaultInterval(end + 1, b, agg));
                        }
                    }
                }
                Interval(a, b, mut agg) => {
                    if end == b {
                        agg.add_cst(cst.clone());
                        res.push(Interval(a, b, agg));
                    } else if end + 1 == b {
                        let var = Point(b, agg.clone());
                        agg.add_cst(cst.clone());
                        if a + 1 == b {
                            res.push(Point(a, agg));
                        } else {
                            res.push(Interval(a, end, agg));
                        }
                        res.push(var);
                    } else {
                        if end == a {
                            let var = if a + 1 == b {
                                Point(b, agg.clone())
                            } else {
                                Interval(end + 1, b, agg.clone())
                            };
                            agg.add_cst(cst.clone());
                            res.push(Point(a, agg));
                            res.push(var);
                        } else {
                            // a < end && end < b
                            let var = Interval(end + 1, b, agg.clone());
                            agg.add_cst(cst.clone());
                            res.push(Interval(a, end, agg));
                            res.push(var);
                        }
                    }
                }

                DefaultInfInterval(a, agg) => {
                    if end == a {
                        res.push(Point(a, init_aggregation_logic_term(agg_f, cst.clone())));
                        res.push(DefaultInfInterval(a + 1, agg))
                    } else {
                        res.push(Interval(
                            a,
                            end,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                        res.push(DefaultInfInterval(end + 1, agg))
                    }
                }
            }
        }
    } else {
        match sats.remove(0) {
            DefaultPoint(tp, _) => {
                res.push(Point(tp, init_aggregation_logic_term(agg_f, cst.clone())));
            }
            Point(tp, mut aggr) => {
                aggr.add_cst(cst.clone());
                res.push(Point(tp, aggr));
            }

            DefaultInterval(a, b, aggr) => {
                if start == a && end == b {
                    res.push(Interval(
                        a,
                        b,
                        init_aggregation_logic_term(agg_f, cst.clone()),
                    ));
                } else if start > a && end == b {
                    if a + 1 == start {
                        res.push(DefaultPoint(a, aggr));
                    } else {
                        res.push(DefaultInterval(a, start - 1, aggr));
                    }
                    res.push(Interval(
                        start,
                        b,
                        init_aggregation_logic_term(agg_f, cst.clone()),
                    ))
                } else if start == a && end < b {
                    let var = if end + 1 == b {
                        DefaultPoint(b, aggr)
                    } else {
                        DefaultInterval(end + 1, b, aggr)
                    };
                    res.push(Interval(
                        start,
                        end,
                        init_aggregation_logic_term(agg_f, cst.clone()),
                    ));
                    res.push(var);
                } else {
                    // a < start && end < b
                    if a + 1 == start {
                        res.push(DefaultPoint(a, aggr.clone()));
                    } else {
                        res.push(DefaultInterval(a, start - 1, aggr.clone()));
                    }

                    if start == end {
                        res.push(Point(
                            start,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                    } else {
                        res.push(Interval(
                            start,
                            end,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                    }

                    if end + 1 == b {
                        res.push(DefaultPoint(b, aggr));
                    } else {
                        res.push(DefaultInterval(end + 1, b, aggr));
                    }
                }
            }
            Interval(a, b, mut aggr) => {
                if start == a && end == b {
                    aggr.add_cst(cst.clone());
                    res.push(Interval(a, b, aggr));
                } else if start > a && end == b {
                    if a + 1 == start {
                        res.push(Point(a, aggr.clone()));
                    } else {
                        res.push(Interval(a, start - 1, aggr.clone()));
                    }
                    aggr.add_cst(cst.clone());
                    res.push(Interval(start, b, aggr))
                } else if start == a && end < b {
                    let var = if end + 1 == b {
                        Point(b, aggr.clone())
                    } else {
                        Interval(end + 1, b, aggr.clone())
                    };
                    aggr.add_cst(cst.clone());
                    res.push(Interval(start, end, aggr));
                    res.push(var);
                } else {
                    // a < start && end < b
                    let old = aggr.clone();
                    if a + 1 == start {
                        res.push(Point(a, old.clone()));
                    } else {
                        res.push(Interval(a, start - 1, old.clone()));
                    }

                    aggr.add_cst(cst.clone());
                    if start == end {
                        res.push(Point(start, aggr));
                    } else {
                        res.push(Interval(start, end, aggr));
                    }

                    if end + 1 == b {
                        res.push(Point(b, old.clone()));
                    } else {
                        res.push(Interval(end + 1, b, old.clone()));
                    }
                }
            }

            DefaultInfInterval(b, aggr) => {
                if b < start {
                    if b + 1 == start {
                        res.push(DefaultPoint(b, aggr.clone()));
                    } else {
                        res.push(DefaultInterval(b, start - 1, aggr.clone()));
                    }

                    if start == end {
                        res.push(Point(
                            start,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                    } else {
                        res.push(Interval(
                            start,
                            end,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                    }
                    res.push(DefaultInfInterval(end + 1, aggr));
                } else {
                    if b == end {
                        res.push(Point(b, init_aggregation_logic_term(agg_f, cst.clone())));
                    } else {
                        res.push(Interval(
                            b,
                            end,
                            init_aggregation_logic_term(agg_f, cst.clone()),
                        ));
                    }

                    res.push(DefaultInfInterval(end + 1, aggr));
                }
            }
        }
    }

    res
}

fn binary_search_interval(tmp: &Vec<AggrInterval>, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return tmp.len() - 1;
}

fn compare(interval: &AggrInterval, time_point: usize) -> i8 {
    match interval {
        DefaultPoint(a, _) | Point(a, _) => {
            if time_point < *a {
                -1
            } else if time_point > *a {
                1
            } else {
                0
            }
        }
        DefaultInterval(a, b, _) | Interval(a, b, _) => {
            if time_point < *a {
                -1
            } else if time_point > *b {
                1
            } else {
                0
            }
        }
        DefaultInfInterval(a, _) => {
            if time_point < *a {
                -1
            } else {
                0
            }
        }
    }
}

#[cfg(test)]
mod test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use itertools::Itertools;
    use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::{AggrInterval, NoGroupAggregationSeqs};
    use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::AggrInterval::{DefaultInfInterval, DefaultInterval, DefaultPoint, Interval, Point};
    use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::{TransmissionRange, TransmissionType, Valuation};

    /*#[allow(unused)]
    fn debug_printer(v: &mut Vec<AggrInterval>) -> String {
        let x = v.iter_mut().map(|a| {
            match a {
                (Point(a, _), b) => format!("({} -> {a})", b.extract()),
                (Interval(a, b, _), c) => format!("({:?} -> {}..{})", c.extract(), a, b),
                (DefaultInfInterval(a, _), b) => format!("({:?} -> {}..inf)", b.extract(), a)
            }
        }).collect::<Vec<String>>();

        x.join(", ")
    }*/

    /// Every `(tp, value)` pair a result map stands for, sorted. Ranges are
    /// expanded so a shape change cannot hide a verdict difference.
    #[allow(unused)]
    fn emitted_pairs(res: &HashMap<Valuation, Vec<TransmissionRange>>) -> Vec<(usize, i64)> {
        let mut out = Vec::new();
        for (val, ranges) in res.iter() {
            let v = match val.first() {
                Some(Int(n)) => *n,
                _ => panic!("unexpected valuation {val:?}"),
            };
            for r in ranges {
                for tp in r.start()..=r.end() {
                    out.push((tp, v));
                }
            }
        }
        out.sort_unstable();
        out
    }

    /// An island above a live gap must be emitted when released, and the gap
    /// must still be emitted later, each exactly once. The old prefix release
    /// could not express this at all.
    #[test]
    fn release_range_emits_an_island_above_a_gap() {
        let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
        aggreg.insert(Int(5), ranges_to_transmission_range(vec![0..6usize]));

        let mut island: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(3, 5, &mut island);
        assert_eq!(vec![(3usize, 5i64), (4, 5), (5, 5)], emitted_pairs(&island));

        // the cover is untouched: a hole would break binary_search_interval
        assert_eq!(0, aggreg.lowest_pending_tp().unwrap());

        let mut gap: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(0, 5, &mut gap);
        assert_eq!(
            vec![(0usize, 5i64), (1, 5), (2, 5)],
            emitted_pairs(&gap),
            "only previously unreleased positions may be emitted"
        );
    }

    #[test]
    fn release_range_is_exactly_once() {
        let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Cnt);
        aggreg.insert(Int(1), ranges_to_transmission_range(vec![0..4usize]));

        let mut first: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(0, 3, &mut first);
        assert_eq!(4, emitted_pairs(&first).len());

        let mut again: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(0, 3, &mut again);
        assert!(emitted_pairs(&again).is_empty(), "no position twice");
    }

    /// The ungrouped aggregate is total, so an untouched tp still has a value.
    #[test]
    fn release_range_emits_the_default_for_untouched_tps() {
        let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
        aggreg.insert(Int(7), ranges_to_transmission_range(vec![5..6usize]));

        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(0, 6, &mut res);
        assert_eq!(
            vec![(0usize, 0i64), (1, 0), (2, 0), (3, 0), (4, 0), (5, 7), (6, 0)],
            emitted_pairs(&res)
        );
    }

    /// Memory comes back only once the released set closes into a PREFIX.
    #[test]
    fn compaction_waits_for_the_released_prefix() {
        let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
        aggreg.insert(Int(2), ranges_to_transmission_range(vec![0..10usize]));

        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(4, 9, &mut res);
        assert_eq!(0, aggreg.lowest_pending_tp().unwrap(), "island must not advance the floor");

        let mut res2: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release_range(0, 3, &mut res2);
        assert_eq!(10, aggreg.lowest_pending_tp().unwrap(), "closing the prefix advances it");
    }

    #[allow(unused)]
    fn debug_result(v: &mut Vec<AggrInterval>) -> Vec<TransmissionType> {
        v.iter_mut()
            .map(|a| match a {
                Point(a, b) => (vec![b.extract()], vec![Single(*a)]),
                Interval(a, b, c) => (vec![c.extract()], vec![Multiple(*a, *b)]),
                DefaultPoint(a, b) => (vec![b.clone()], vec![Single(*a)]),
                DefaultInterval(a, b, c) => (vec![c.clone()], vec![Multiple(*a, *b)]),
                DefaultInfInterval(a, b) => (vec![b.clone()], vec![Single(*a)]),
            })
            .collect()
    }

    #[test]
    fn insert_test() {
        let correct = vec![
            (vec![Int(0)], vec![Multiple(0, 2)]),
            (vec![Int(15)], vec![Multiple(3, 4)]),
            (vec![Int(35)], vec![Single(5)]),
            (vec![Int(15)], vec![Multiple(6, 9)]),
            (vec![Int(0)], vec![Multiple(10, 14)]),
            (vec![Int(30)], vec![Multiple(15, 19)]),
            (vec![Int(45)], vec![Multiple(20, 22)]),
            (vec![Int(15)], vec![Multiple(23, 24)]),
            (vec![Int(0)], vec![Single(25)]),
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
            let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges_to_transmission_range(ranges.clone()));
            }
            assert_eq!(correct, debug_result(&mut aggreg.sats));
            i += 1;
        }
    }

    #[test]
    fn insert_test1() {
        let correct = vec![
            (vec![Int(0)], vec![Multiple(0, 2)]),
            (vec![Int(15)], vec![Multiple(3, 4)]),
            (vec![Int(35)], vec![Single(5)]),
            (vec![Int(15)], vec![Multiple(6, 9)]),
            (vec![Int(0)], vec![Multiple(10, 12)]),
            (vec![Int(100)], vec![Single(13)]),
            (vec![Int(0)], vec![Single(14)]),
            (vec![Int(30)], vec![Multiple(15, 19)]),
            (vec![Int(45)], vec![Multiple(20, 22)]),
            (vec![Int(15)], vec![Multiple(23, 24)]),
            (vec![Int(0)], vec![Single(25)]),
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
            let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges_to_transmission_range(ranges.clone()));
            }
            assert_eq!(correct, debug_result(&mut aggreg.sats));
            i += 1;
        }
    }

    #[test]
    fn debug() {
        let correct = vec![
            (vec![Int(30)], vec![Single(0)]),
            (vec![Int(0)], vec![Single(1)]),
        ];

        let vals = vec![(Int(30), vec![0..1])];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges_to_transmission_range(ranges.clone()));
            }
            assert_eq!(correct, debug_result(&mut aggreg.sats));
            i += 1;
        }
    }

    #[test]
    fn release_test() {
        let correct = vec![
            (vec![Int(0)], vec![Multiple(0, 2)]),
            (vec![Int(15)], vec![Multiple(3, 4)]),
            (vec![Int(35)], vec![Single(5)]),
            (vec![Int(15)], vec![Multiple(6, 9)]),
            (vec![Int(0)], vec![Multiple(10, 12)]),
            (vec![Int(100)], vec![Single(13)]),
            (vec![Int(0)], vec![Single(14)]),
            (vec![Int(30)], vec![Multiple(15, 19)]),
            (vec![Int(45)], vec![Multiple(20, 22)]),
            (vec![Int(15)], vec![Multiple(23, 24)]),
            (vec![Int(0)], vec![Single(25)]),
        ];

        let vals = vec![
            (Int(10), vec![3..10usize, 20..25]),
            (Int(5), vec![3..10, 20..25]),
            (Int(20), vec![5..6]),
            (Int(100), vec![13..14]),
            (Int(30), vec![15..23]),
        ];

        let mut aggreg = NoGroupAggregationSeqs::init(Int(0), AggFunc::Sum);
        for (val, ranges) in vals {
            aggreg.insert(val.clone(), ranges_to_transmission_range(ranges.clone()));
        }
        assert_eq!(correct, debug_result(&mut aggreg.sats));

        let correct1 = vec![
            (vec![Int(0)], vec![Multiple(11, 12)]),
            (vec![Int(100)], vec![Single(13)]),
            (vec![Int(0)], vec![Single(14)]),
            (vec![Int(30)], vec![Multiple(15, 19)]),
            (vec![Int(45)], vec![Multiple(20, 22)]),
            (vec![Int(15)], vec![Multiple(23, 24)]),
            (vec![Int(0)], vec![Single(25)]),
        ];

        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release(10usize, &mut res);
        assert_eq!(correct1, debug_result(&mut aggreg.sats));
        println!("{:?}", res);

        let correct1 = vec![(vec![Int(0)], vec![Single(28)])];
        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
        aggreg.release(27usize, &mut res);
        assert_eq!(correct1, debug_result(&mut aggreg.sats));
        println!("{:?}", res);
    }
}
