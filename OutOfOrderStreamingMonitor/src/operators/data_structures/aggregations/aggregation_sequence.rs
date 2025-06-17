use std::collections::HashMap;
use std::ops::Range;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequence::AggrInterval::{InfInterval, Interval, Point};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{TransmissionRange, Valuation};
use crate::types::TransmissionRange::{Multiple, Single};


enum AggrInterval {
    Point(usize, Box<dyn AggregationLogic>),
    Interval(usize, usize, Box<dyn AggregationLogic>),
    InfInterval(usize, Box<dyn AggregationLogic>)
}

enum SpecialCase {IntervalCase, InfIntervalCase}

impl AggrInterval {
    pub fn lower_than(&self, k: usize) -> bool {
        match self {
            Point(b, _) | Interval(_, b, _) | InfInterval(b, _) => *b <= k,
        }
    }

    pub fn clone(&mut self) -> AggrInterval {
        match self {
            Point(a, b) => Point(*a, b.clone()),
            Interval(a, b, c) => Interval(*a, *b, c.clone()),
            InfInterval(a, b) => InfInterval(*a, b.clone())
        }
    }
}

pub struct AggregationSeqs { sats: Vec<AggrInterval> }

impl AggregationSeqs {
    pub fn init(default: Box<dyn AggregationLogic>) -> Self {
        AggregationSeqs {
            sats: vec![InfInterval(0usize, default)]
        }
    }

    pub fn insert(self: &mut Self, cst: Constant, ranges: Vec<Range<usize>>) {
        for range in ranges_to_transmission_range(ranges) {
            let start_index = binary_search_interval(&self.sats, range.start());
            let mut upper_ind = start_index;
            loop { if self.sats[upper_ind].lower_than(range.end()) { upper_ind += 1usize; } else { break } }

            let tmp = (start_index..upper_ind+1)
                .map(|i| self.sats[i].clone())
                .collect::<Vec<AggrInterval>>();

            let mut prefix = self.sats.drain(0..start_index).collect::<Vec<AggrInterval>>();
            prefix.append(&mut merge_intervals(tmp, cst.clone(), range));
            prefix.append(&mut self.sats.drain(upper_ind+1..self.sats.len()).collect());

            self.sats = prefix;
        }
    }

    pub fn release(self: &mut Self, up_to: usize, res: &mut HashMap<Valuation, Vec<TransmissionRange>>) {

        let mut index: Option<usize> = None;
        let mut special_case: Option<SpecialCase> = None;
        let mut running_index = 0usize;
        loop {
            if let Some(aggr_inf) = self.sats.get(running_index) {
                match aggr_inf {
                    Point(a, _) => if a <= &up_to { index = Some(running_index); } else { break },
                    Interval(a, b, _) => {
                        if b <= &up_to { index = Some(running_index); }
                        else if &up_to < b && &up_to >= a {
                            index = Some(running_index);
                            special_case = Some(SpecialCase::IntervalCase);
                            break
                        }
                        else { break}
                    }
                    InfInterval(a, _) => {
                        if a <= &up_to {
                            index = Some(running_index);
                            special_case = Some(SpecialCase::InfIntervalCase);
                            break
                        }
                    }
                }
            } else { break }
            running_index += 1;
        }

        if let Some(ind) = index {
            let mut tmp_res = match special_case {
                None => {
                    self.sats.drain(..=ind).collect::<Vec<AggrInterval>>()
                }
                Some(SpecialCase::InfIntervalCase) => {
                    let mut res = self.sats.drain(..ind).collect::<Vec<AggrInterval>>();
                    if let Some(InfInterval(a, agg)) = self.sats.get_mut(ind) {
                        if *a+1 == up_to {
                            res.push(Point(*a, agg.clone()))
                        } else {
                            res.push(Interval(*a, up_to, agg.clone()))
                        }

                        self.sats[ind] = InfInterval(up_to+1, agg.clone());
                    }
                    res
                }
                Some(SpecialCase::IntervalCase) => {
                    let mut res = self.sats.drain(..ind).collect::<Vec<AggrInterval>>();
                    if let Some(Interval(a, b, agg)) = self.sats.get_mut(ind) {
                        if *a+1 == up_to {
                            res.push(Point(*a, agg.clone()))
                        } else {
                            res.push(Interval(*a, up_to, agg.clone()))
                        }

                        if up_to+1 == *b {
                            self.sats[ind] = Point(*b, agg.clone());
                        } else {
                            self.sats[ind] = Interval(up_to+1, *b, agg.clone())
                        }
                    }
                    res
                }
            };

            for aggr in tmp_res.iter_mut() {
                match aggr {
                    Point(a, agg) => {
                        transmission_ranges_to_result(vec![agg.extract()], vec![Single(*a)], res)
                    }
                    Interval(a, b, agg) => {
                        transmission_ranges_to_result(vec![agg.extract()], vec![Multiple(*a, *b)], res)
                    }
                    _ => {}
                }
            }
        }
    }
}




fn merge_intervals(sats: Vec<AggrInterval>, cst: Constant, r: TransmissionRange) -> Vec<AggrInterval> {
    let mut res = Vec::with_capacity(sats.len());
    let (start, end) = (r.start(), r.end());

    for sat in sats {
        match sat {
            Point(tp, mut aggr) => {
                aggr.add_cst(cst.clone());
                res.push(Point(tp, aggr));
            }
            Interval(a, b, mut aggr) => {
                if start == a && end == b {
                    aggr.add_cst(cst.clone());
                    res.push(Interval(a, b, aggr))
                } else if start > a && end == b {
                    if a+1 == start {
                        res.push(Point(a, aggr.clone()));
                    } else {
                        res.push(Interval(a, start-1, aggr.clone()));
                    }
                    aggr.add_cst(cst.clone());
                    res.push(Interval(start, b, aggr))
                } else if start == a && end < b {
                    let val =if end+1 == b {
                        Point(b, aggr.clone())
                    } else {
                        Interval(end+1,b, aggr.clone())
                    };
                    aggr.add_cst(cst.clone());
                    res.push(Interval(start, end, aggr));
                    res.push(val);
                } else { // a < start && end < b
                    let mut old = aggr.clone();
                    if a+1==start {
                        res.push(Point(a, old.clone()));
                    } else {
                        res.push(Interval(a, start-1, old.clone()));
                    }

                    aggr.add_cst(cst.clone());
                    res.push(Interval(start, end, aggr));

                    if end+1==b {
                        res.push(Point(b, old.clone()));
                    } else {
                        res.push(Interval(end+1, b, old.clone()));
                    }
                }
            }
            InfInterval(b, mut aggr) => {
                if b < start {
                    if b+1==start {
                        res.push(Point(b, aggr.clone()));
                    } else {
                        res.push(Interval(b, start-1, aggr.clone()));
                    }
                } else {
                    let old = aggr.clone();
                    aggr.add_cst(cst.clone());
                    res.push(Interval(b, end, aggr));
                    res.push(InfInterval(end+1, old));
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
        InfInterval(a, _) => if time_point < *a { -1 } else { 0 },
    }
}