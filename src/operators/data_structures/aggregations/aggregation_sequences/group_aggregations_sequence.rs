use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::ops::Range;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrInterval::{Interval, Point};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrIntervalReturn::{RInterval, RPoint};
use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic_term;
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::types::{TransmissionRange, Valuation};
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
        }
    }

    pub fn range_insert(self: &mut Self, cst: Constant, ranges: Vec<TransmissionRange>) {
        for range in ranges {
            //println!("==========\n  Before extend {:?}", self.sats);
            match find_relevant_interval(&self.sats, range.clone()) {
                Position::Inside(start_ind, upper_ind) => {
                    //println!("start index {:?}   upper index {:?}", start_ind, upper_ind);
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
                    self.sats.push(new_elem)
                }
            }
            //println!("  After extend {:?}\n==========", self.sats);
        }
        combine_adjacent_aggr_intervals(&mut self.sats);
    }

    pub fn insert(self: &mut Self, cst: Constant, ranges: Vec<Range<usize>>) {
        self.range_insert(cst, ranges_to_transmission_range(ranges));
    }

    pub fn release_all(
        self: &mut Self,
        group: Vec<Constant>,
        res: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) {
        let mut tmp_group = Vec::with_capacity(group.len() + 1);
        tmp_group.push(Int(0));
        tmp_group.extend(group);
        for aggr in self.sats.iter_mut() {
            match aggr {
                Point(a, agg) => {
                    tmp_group[0] = agg.extract();
                    transmission_ranges_to_result(tmp_group.clone(), vec![Single(*a)], res);
                }
                Interval(a, b, agg) => {
                    tmp_group[0] = agg.extract();
                    transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(*a, *b)], res);
                }
            }
        }
        self.sats.clear();
    }

    pub fn release(
        self: &mut Self,
        up_to: usize,
        group: Vec<Constant>,
        res: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) -> CleanUp {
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
                        transmission_ranges_to_result(tmp_group.clone(), vec![Single(a)], res);
                    }
                    Interval(a, b, mut agg) => {
                        tmp_group[0] = agg.extract();
                        transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(a, b)], res);
                    }
                }
            }

            for aggr in tail {
                match aggr {
                    RPoint(a, agg) => {
                        tmp_group[0] = agg;
                        transmission_ranges_to_result(tmp_group.clone(), vec![Single(a)], res);
                    }
                    RInterval(a, b, agg) => {
                        tmp_group[0] = agg;
                        transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(a, b)], res);
                    }
                }
            }
        }
        if self.sats.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    }
}

fn combine_adjacent_aggr_intervals(intervals: &mut Vec<AggrInterval>) {
    if intervals.is_empty() || intervals.len() == 1 {
        return;
    }
    let mut result = Vec::new();
    let mut current = intervals.remove(0);
    for next in intervals.drain(..) {
        match (&current, &next) {
            (Point(x, logic1), Point(y, logic2)) if *y == x + 1 && logic1 == logic2 => {
                current = Interval(*x, *y, logic1.clone());
            }
            (Interval(start, end, logic1), Point(y, logic2))
                if *y == end + 1 && logic1 == logic2 =>
            {
                current = Interval(*start, *y, logic1.clone());
            }
            (Point(x, logic1), Interval(y, end, logic2)) if *y == x + 1 && logic1 == logic2 => {
                current = Interval(*x, *end, logic1.clone());
            }
            (Interval(start, end, logic1), Interval(y, x, logic2))
                if *y == end + 1 && logic1 == logic2 =>
            {
                current = Interval(*start, *x, logic1.clone());
            }
            _ => {
                result.push(current);
                current = next.clone();
            }
        }
    }

    result.push(current);
    intervals.extend(result)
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
            } else if a < start {
                if a + 1 == start {
                    res.push(Point(a, agg.clone()));
                } else {
                    res.push(Interval(a, start - 1, agg.clone()));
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
                tail.push(Interval(a, end, agg));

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
                //println!("Elem last {:?}\nElem first {:?}", elem_last, next_first);
                if (elem_last + 1) - next_first == 1 {
                    res.push(Point(elem_last + 1, new));
                } else {
                    res.push(Interval(elem_last + 1, next_first - 1, new));
                }
            }
        }
    }

    if let Some(first_elem) = mid.first() {
        let elem_first = first_elem.lower();
        //println!("last    {}    ====    {}", first, elem_first);
        if elem_first < first {
            let new = init_aggregation_logic_term(agg_f, cst.clone());
            if elem_first + 1 == first {
                res.push(Point(elem_first, new));
            } else {
                res.push(Interval(elem_first, first - 1, new));
            }
        }
    }

    if let Some(last_elem) = mid.last() {
        let elem_last = last_elem.lower();
        //println!("Last   {}    ==    {}", last, elem_last);
        if last < elem_last {
            let new = init_aggregation_logic_term(agg_f, cst.clone());
            if last + 1 == elem_last {
                mid.push(Point(elem_last, new));
            } else {
                mid.push(Interval(last + 1, elem_last, new))
            }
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
                    //println!("    Interval Point");
                    if start + 1 == end {
                        //println!("   1");
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if old.eq(&agg) {
                            res.push(Interval(a, end, agg));
                        } else {
                            if start == a {
                                res.push(Point(a, agg));
                                res.push(Point(end, old));
                            } else {
                                res.push(Point(a, old));
                                res.push(Point(end, agg));
                            }
                        }
                    } else {
                        //println!("   2");
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if old.eq(&agg) {
                            if start == a {
                                res.push(Interval(a, end, agg));
                            } else if end == a {
                                res.push(Interval(start, end, agg));
                            } else {
                                if start + 1 == a || a + 1 == end {
                                    res.push(Interval(start, end, agg));
                                } else {
                                    //println!("   2.4");
                                    let new = init_aggregation_logic_term(agg_f, cst);
                                    if new.eq(&agg) {
                                        res.push(Interval(start, end, new));
                                    } else {
                                        res.push(Interval(start, a - 1, new.clone()));
                                        res.push(Point(a, agg));
                                        res.push(Interval(a + 1, end, new));
                                    }
                                }
                            }
                        } else {
                            if start == a {
                                res.push(Point(a, agg));
                                res.push(Interval(a + 1, end, old));
                            } else if end == a {
                                res.push(Interval(start, end - 1, old));
                                res.push(Point(end, agg));
                            } else {
                                if start + 1 == a && a + 1 == end {
                                    //println!("   2.1");
                                    res.push(Point(start, old.clone()));
                                    res.push(Point(a, agg));
                                    res.push(Point(end, old));
                                } else if a + 1 == end {
                                    //println!("   2.2");
                                    res.push(Interval(start, a - 1, old.clone()));
                                    res.push(Point(a, agg));
                                    res.push(Point(end, old));
                                } else if start + 1 == a {
                                    //println!("   2.3");
                                    res.push(Point(start, old.clone()));
                                    res.push(Point(a, agg));
                                    res.push(Interval(a + 1, end, old));
                                } else {
                                    //println!("   2.4");
                                    let new = init_aggregation_logic_term(agg_f, cst);
                                    res.push(Interval(start, a - 1, new.clone()));
                                    res.push(Point(a, agg));
                                    res.push(Interval(a + 1, end, new));
                                }
                            }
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

                            agg.add_cst(cst.clone());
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

                            agg.add_cst(cst.clone());
                            res.push(Interval(start, end, agg));

                            let post_fix = if end + 1 == b {
                                Point(end, old)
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
                        if old.eq(&old) {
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
    use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::{AggrInterval, GroupAggregationSeqs};
    use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrInterval::{Interval, Point};
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::TransmissionType;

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
}
