use timely::Container;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::AggrInterval::{Interval, Point};
use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic_term;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::TransmissionRange;

#[derive(Clone)]
enum AggrInterval {
    Point(usize, Box<dyn AggregationLogic>),
    Interval(usize, usize, Box<dyn AggregationLogic>),
}

impl AggrInterval {
    pub fn lower_eq_than(&self, k: usize) -> bool {
        match self {
            Point(b, _) => *b <= k,
            Interval(a, b, _) => *b <= k || *a <= k
        }
    }

    pub fn lower(&self) -> usize {
        match self { Point(a, _) | Interval(a, _, _) => *a }
    }

    pub fn upper(&self) -> usize {
        match self { Point(a, _) | Interval(_, a, _) => *a }
    }
}

pub struct GroupAggregationSeqs {
    sats: Vec<AggrInterval>,
    aggregation_func: AggFunc,
}

impl GroupAggregationSeqs {
    pub fn init(agg_fn: AggFunc) -> Self {
        GroupAggregationSeqs {
            sats: Vec::with_capacity(2),
            aggregation_func: agg_fn,
        }
    }

    pub fn range_insert(self: &mut Self, cst: Constant, ranges: Vec<TransmissionRange>) {
        if self.sats.is_empty() {
            self.sats = ranges.iter().map(|range| {
                match range {
                    TransmissionRange::Single(a) => {
                        Point(*a, init_aggregation_logic_term(self.aggregation_func, cst.clone()))
                    }
                    TransmissionRange::Multiple(a, b) => {
                        Interval(*a, *b, init_aggregation_logic_term(self.aggregation_func, cst.clone()))
                    }
                }
            }).collect::<Vec<AggrInterval>>();
        } else {
            for range in ranges {
                let start_index = binary_search_interval(&self.sats, range.start());
                let mut upper_ind = start_index;
                let mut running_index = start_index;
                loop {
                    if let Some(agt) = self.sats.get(running_index) {
                        if !agt.lower_eq_than(range.end()) { break } else { upper_ind = running_index; }
                    } else { break }
                    if running_index+1 >= self.sats.len() { break } else {  running_index += 1usize; }
                }

                let tmp = start_index..upper_ind+1;
                let mut merged = Vec::with_capacity(tmp.len()+1);
                merged.append(&mut merge_intervals(&mut self.sats.drain(start_index..).collect(), cst.clone(), range, self.aggregation_func));
                self.sats.splice(tmp, merged);
            }
        }
    }
}

fn merge_intervals(sats: &mut Vec<AggrInterval>, cst: Constant, r: TransmissionRange, agg_f: AggFunc) -> Vec<AggrInterval> {
    if sats.len() == 1 { merge_one(sats, cst, r, agg_f) } else { merge_multiple(sats, cst, r, agg_f) }
}

fn merge_multiple(sats: &mut Vec<AggrInterval>, cst: Constant, r: TransmissionRange, agg_f: AggFunc) -> Vec<AggrInterval> {
    let mut res = Vec::new();
    let (start, end) = (r.start(), r.end());

    let first = match sats.remove(0) {
        Point(a, mut agg) => {
            if start < a {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if start+1 == a {
                    res.push(Point(start, new));
                } else {
                    res.push(Interval(start, a-1, new));
                }
            }
            agg.add_cst(cst.clone());
            res.push(Point(a, agg));
            a
        }
        Interval(a, b, mut agg) => {
            if start < a {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if start+1 == a {
                    res.push(Point(start, new));
                } else {
                    res.push(Interval(start, a-1, new));
                }
            } else if a < start {
                if a+1 == start {
                    res.push(Point(a, agg.clone()));
                } else {
                    res.push(Interval(a, start-1, agg.clone()));
                }
            } else { // a == start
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
                    tail.push(Interval(a+1, end, new));
                }
            }
            a
        }
        Interval(a, b, mut agg) => {
            if b < end {
                agg.add_cst(cst.clone());
                tail.push(Interval(a, b, agg));

                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if b+1 == end {
                    tail.push(Point(end, new));
                } else {
                    tail.push(Interval(b+1, end, new));
                }
            } else if end < b {
                let old = agg.clone();
                agg.add_cst(cst.clone());
                tail.push(Interval(a, end, agg));

                if end+1 == b {
                    tail.push(Point(b, old));
                } else {
                    tail.push(Interval(end+1, b, old));
                }
            } else {
                agg.add_cst(cst.clone());
                tail.push(Interval(a, b, agg));
            }
            a
        }
    };


    sats.iter_mut().for_each(|elem| {
        match elem {
            Point(_, agg)
            | Interval(_, _, agg) => { agg.add_cst(cst.clone()); }
        }
    });

    let mut mid = Vec::with_capacity(sats.len());
    let mut iter = sats.drain(..).peekable();
    while let Some(elem) = iter.next() {
        let elem_last = elem.upper();
        mid.push(elem);
        if let Some(next) = iter.peek() {
            let next_first = next.lower();
            if !(elem_last+1 == next_first) {
                let new = init_aggregation_logic_term(agg_f, cst.clone());
                if (elem_last+1) - next_first == 1 {
                    res.push(Point(elem_last+1, new));
                } else {
                    res.push(Interval(elem_last+1, next_first-1, new));
                }
            }
        }
    }

    if let Some(first_elem) = mid.first() {
        let elem_first = first_elem.lower();
        if first < elem_first {
            let new = init_aggregation_logic_term(agg_f, cst.clone());
            if first+1 == elem_first {
                res.push(Point(first, new));
            } else {
                res.push(Interval(first, elem_first-1, new));
            }
        }
    }

    if let Some(last_elem) = mid.last() {
        let elem_last = last_elem.lower();
        if elem_last < last {
            let new = init_aggregation_logic_term(agg_f, cst.clone());
            if elem_last+1 == last {
                mid.push(Point(last, new));
            } else {
                mid.push(Interval(elem_last+1, last, new))
            }
        }
    }

    res.extend(mid);
    res.extend(tail);
    res
}

fn merge_one(sats: &mut Vec<AggrInterval>, cst: Constant, r: TransmissionRange, agg_f: AggFunc) -> Vec<AggrInterval> {
    let mut res = Vec::with_capacity(2);
    let elem = sats.remove(0);
    match r {
        TransmissionRange::Single(val) => {
            match elem {
                Point(a, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Point(a, agg));
                }
                Interval(a, b, mut agg) => {
                    if a+1 == b {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if val == a {
                            res.push(Point(a, agg));
                            res.push(Point(b, old));
                        } else {
                            res.push(Point(a, old));
                            res.push(Point(b, agg));
                        }
                    } else {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if val == a {
                            res.push(Point(a, agg));
                            res.push(Interval(a+1, b, old));
                        } else if val == b {
                            res.push(Interval(a, b-1, old));
                            res.push(Point(b, agg));
                        } else {
                            if a+1 == val && val+1 == b {
                                res.push(Point(a, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Point(b, old));
                            } else if val+1 == b {
                                res.push(Interval(a, val-1, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Point(b, old));
                            } else if a+1 == val {
                                res.push(Point(a, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Interval(val+1, b, old));
                            } else {
                                res.push(Interval(a, val-1, old.clone()));
                                res.push(Point(val, agg));
                                res.push(Interval(val+1, b, old));
                            }
                        }
                    }
                }
            }
        }
        TransmissionRange::Multiple(start, end) => {
            match elem {
                Point(a, mut agg) => {
                    if start + 1 == end {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if start == a {
                            res.push(Point(a, agg));
                            res.push(Point(end, old));
                        } else {
                            res.push(Point(a, old));
                            res.push(Point(end, agg));
                        }
                    } else {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        if start == a {
                            res.push(Point(a, agg));
                            res.push(Interval(a+1, end, old));
                        } else if end == a {
                            res.push(Interval(a, end-1, old));
                            res.push(Point(end, agg));
                        } else {
                            if start+1 == a && a+1 == end {
                                res.push(Point(start, old.clone()));
                                res.push(Point(a, agg));
                                res.push(Point(end, old));
                            } else if a+1 == end {
                                res.push(Interval(start, a-1, old.clone()));
                                res.push(Point(a, agg));
                                res.push(Point(end, old));
                            } else if start+1 == a {
                                res.push(Point(start, old.clone()));
                                res.push(Point(a, agg));
                                res.push(Interval(a+1, end, old));
                            } else {
                                res.push(Interval(start, a-1, old.clone()));
                                res.push(Point(a, agg));
                                res.push(Interval(start+1, end, old));
                            }
                        }
                    }
                }
                Interval(a, b, mut agg) => {
                    if start == a && end == b {
                        agg.add_cst(cst.clone());
                        res.push(Interval(start, end, agg));
                    } else if start < a && b < end {
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        let prefix = if start+1 == a {
                            Point(start, new.clone())
                        } else {
                            Interval(start, a-1, new.clone())
                        };
                        res.push(prefix);

                        agg.add_cst(cst.clone());
                        res.push(Interval(a, b, agg));

                        let post_fix = if b+1 == end {
                            Point(end, new)
                        } else {
                            Interval(b+1, end, new)
                        };
                        res.push(post_fix);
                    } else if a < start && end < b {
                        let old = agg.clone();
                        let prefix = if a+1 == start {
                            Point(a, old.clone())
                        } else {
                            Interval(a, start-1, old.clone())
                        };
                        res.push(prefix);

                        agg.add_cst(cst.clone());
                        res.push(Interval(start, end, agg));

                        let post_fix = if end+1 == b {
                            Point(end, old)
                        } else {
                            Interval(end+1, b, old)
                        };
                        res.push(post_fix);
                    } else if start == a && end > b {
                        agg.add_cst(cst.clone());
                        res.push(Interval(start, b, agg));

                        let new = init_aggregation_logic_term(agg_f, cst);
                        let prefix = if b+1 == end {
                            Point(end, new)
                        } else {
                            Interval(b+1, end, new)
                        };
                        res.push(prefix);
                    } else if start == a && end < b {
                        let old = agg.clone();
                        agg.add_cst(cst.clone());
                        res.push(Interval(start, end, agg));

                        let prefix = if end+1 == b {
                            Point(b, old)
                        } else {
                            Interval(end+1, b, old)
                        };
                        res.push(prefix);
                    } else if start < a && b == end {
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        let prefix = if start+1 == a {
                            Point(start, new)
                        } else {
                            Interval(start, a-1, new)
                        };
                        res.push(prefix);

                        agg.add_cst(cst);
                        res.push(Interval(a, end, agg));
                    } else if a < start && b == end {
                       let prefix = if a+1 == start {
                            Point(a, agg.clone())
                        } else {
                            Interval(a, start-1, agg.clone())
                        };
                        res.push(prefix);

                        agg.add_cst(cst);
                        res.push(Interval(start, end, agg));
                    } else if start < a && end < b && a <= end {
                        let new = init_aggregation_logic_term(agg_f, cst.clone());
                        let old = agg.clone();
                        let prefix = if start+1 == a {
                            Point(start, new)
                        } else {
                            Interval(start, a-1, new)
                        };
                        res.push(prefix);

                        agg.add_cst(cst);
                        let middle = if a == end {
                            Point( end, agg)
                        } else {
                            Interval(a, end, agg)
                        };
                        res.push(middle);

                        let postfix = if end+1 == b {
                            Point(b, old)
                        } else {
                            Interval(end+1, b, old)
                        };
                        res.push(postfix);
                    } else { //if a < start && b < end && start <= b {
                        let old = agg.clone();
                        let prefix = if a+1 == start {
                            Point(a, old)
                        } else {
                            Interval(a, start-1, old)
                        };
                        res.push(prefix);

                        agg.add_cst(cst.clone());
                        let middle = if start == b {
                            Point(b, agg)
                        } else {
                            Interval(start, b, agg)
                        };
                        res.push(middle);

                        let new = init_aggregation_logic_term(agg_f, cst);
                        let postfix = if b+1 == end {
                            Point(b, new)
                        } else {
                            Interval(end+1, b, new)
                        };
                        res.push(postfix);
                    }
                }
            }
        }
    }
    res
}

fn binary_search_interval(tmp : &Vec<AggrInterval>, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 { return mid as usize; }
        else if comp == 1 { start = mid + 1; }
        else { end = mid - 1; }
    }
    return tmp.len() - 1;
}

fn compare(interval : &AggrInterval, time_point : usize) -> i8 {
    match interval {
        Point(a, _) => if time_point < *a { -1 } else if time_point > *a { 1 } else { 0 },
        Interval(a, b, _) => if time_point < *a { -1 } else if time_point > *b { 1 } else { 0 },
    }
}