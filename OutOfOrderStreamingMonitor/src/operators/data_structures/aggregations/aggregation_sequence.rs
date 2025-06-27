use std::collections::{HashMap};
use std::ops::Range;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequence::AggrInterval::{InfInterval, Interval, Point};
use crate::operators::data_structures::aggregations::aggregation_sequence::AggrIntervalReturn::{RInterval, RPoint};
use crate::operators::data_structures::aggregations::aggregation_types::{init_aggregation_logic};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal, DecimalOrInf};
use crate::parser::formula_syntax_tree::Constant::{Flt, Int};
use crate::parser::formula_syntax_tree::DecimalOrInf::{MinusInf, PlusInf};
use crate::parser::signature_parser::SigType;
use crate::types::{TransmissionRange, Valuation};
use crate::types::TransmissionRange::{Multiple, Single};

enum AggrInterval {
    Point(usize, Aggregator),
    Interval(usize, usize, Aggregator),
    InfInterval(usize, Aggregator)
}

enum AggrIntervalReturn {
    RPoint(usize, Constant, bool),
    RInterval(usize, usize, Constant),
}

#[derive(Debug)]
enum SpecialCase {IntervalCase, InfIntervalCase}

impl AggrInterval {
    pub fn lower_eq_than(&self, k: usize) -> bool {
        match self {
            Point(b, _)  | InfInterval(b, _) => *b <= k,
            Interval(a, b, _) => *b <= k || *a <= k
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

pub struct Aggregator {
    aggregation_logic: Option<Box<dyn AggregationLogic>>,
    default: Constant,
    aggregation_func: AggFunc,
}

impl Aggregator {
    pub fn init(default: Constant, aggregation_func: AggFunc) -> Self {
        Aggregator {
            aggregation_logic: None,
            default,
            aggregation_func
        }
    }

    pub fn add_cst(&mut self, cst: Constant) {
        if let Some(agg) = &mut self.aggregation_logic {
            agg.add_cst(cst);
        } else {
            self.aggregation_logic = Some(init_aggregation_logic(self.aggregation_func, &vec![cst], 0usize));
        }
    }

    pub fn remained_default(&mut self) -> bool {
        self.aggregation_logic.is_none()
    }

    pub fn clone(&mut self) -> Self {
        Aggregator {
            aggregation_logic: self.aggregation_logic.clone(),
            default: self.default.clone(),
            aggregation_func: self.aggregation_func
        }
    }

    pub fn extract(&mut self) -> Constant {
        if let Some(agg) = &mut self.aggregation_logic {
            agg.extract()
        } else { self.default.clone() }
    }
}


pub fn decide_default(default: Constant, agg_fn: AggFunc) -> Constant {
    match default {
        Int(_) => Int(0),
        Constant::Str(_) => match agg_fn {
            AggFunc::Cnt => Int(0),
            AggFunc::Max | AggFunc::Min => Constant::Str("".to_string()),
            AggFunc::Sum | AggFunc::Avg | AggFunc::Med => panic!("Aggregation SUM/AVG/MED Operation undefined on Strings"),
        }
        Flt(_) => match agg_fn {
            AggFunc::Sum | AggFunc::Avg |
            AggFunc::Cnt | AggFunc::Med => Flt(DecimalOrInf::Decimal(Decimal::new(0f64))),
            AggFunc::Max => Flt(MinusInf),
            AggFunc::Min => Flt(PlusInf)
        }
    }
}

pub fn decide_default_type(default: SigType, agg_fn: AggFunc) -> Constant {
    match default {
        SigType::INT => Int(0),
        SigType::STRING => match agg_fn {
            AggFunc::Cnt => Int(0),
            AggFunc::Max | AggFunc::Min => Constant::Str("".to_string()),
            AggFunc::Sum | AggFunc::Avg | AggFunc::Med => panic!("Aggregation SUM/AVG/MED Operation undefined on Strings"),
        }
        SigType::FLOAT => match agg_fn {
            AggFunc::Sum | AggFunc::Avg |
            AggFunc::Cnt | AggFunc::Med => Flt(DecimalOrInf::Decimal(Decimal::new(0f64))),
            AggFunc::Max => Flt(MinusInf),
            AggFunc::Min => Flt(PlusInf)
        }
    }
}


impl AggregationSeqs {
    pub fn init(default: Constant, agg_fn: AggFunc) -> Self {
        let default_cst = decide_default(default, agg_fn);
        AggregationSeqs {
            sats: Vec::from([InfInterval(0usize, Aggregator::init(default_cst, agg_fn))])
        }
    }

    pub fn range_insert(self: &mut Self, cst: Constant, ranges: Vec<TransmissionRange>) {
        for range in ranges {
            let start_index = binary_search_interval(&self.sats, range.start());
            let mut upper_ind = start_index;
            let mut running_index = start_index;
            loop {
                if let Some(agg) = self.sats.get(running_index) {
                    if !agg.lower_eq_than(range.end()) { break } else {
                        upper_ind = running_index;
                    }
                } else { break }
                if running_index+1 >= self.sats.len() { break } else {  running_index += 1usize; }
            }

            let tmp = (start_index..upper_ind+1);
            if upper_ind+1 == self.sats.len() {
                let mut merged = Vec::with_capacity(tmp.len()+1);
                merged.append(&mut merge_intervals(&mut self.sats.drain(start_index..).collect(), cst.clone(), range));
                self.sats.extend(merged);
            } else {
                let tail = self.sats.split_off(upper_ind+1);
                let mut merged = Vec::with_capacity(tmp.len()+1);
                merged.append(&mut merge_intervals(&mut self.sats.drain(start_index..).collect(), cst.clone(), range));
                self.sats.extend(merged);
                self.sats.extend(tail);
            }
        }
    }

    pub fn insert(self: &mut Self, cst: Constant, ranges: Vec<Range<usize>>) {
        //println!("\nInsert {} {:?}\nState before {:?}", cst, ranges,  debug_result(&mut self.sats));
        self.range_insert(cst, ranges_to_transmission_range(ranges));
        //println!("State After {:?}\n", debug_result(&mut self.sats));
    }

    pub fn release_all(self: &mut Self, highest_tp: usize, group: Vec<Constant>, res: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
        let has_group_variables = !group.is_empty();
        let mut tmp_group = Vec::with_capacity(group.len()+1);
        tmp_group.push(Int(0));
        tmp_group.extend(group);
        for aggr in self.sats.iter_mut() {
            match aggr {
                Point(a, agg) => {
                    if has_group_variables && agg.remained_default() { continue }
                    tmp_group.insert(0, agg.extract());
                    transmission_ranges_to_result(tmp_group.clone(), vec![Single(*a)], res)
                }
                Interval(a, b, agg) => {
                    if has_group_variables && agg.remained_default() { continue }
                    tmp_group.insert(0, agg.extract());
                    transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(*a, *b)], res)
                }
                InfInterval(a, agg) => {
                    if has_group_variables && agg.remained_default() { continue }
                    tmp_group.insert(0, agg.extract());
                    if *a < highest_tp {
                        transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(*a, highest_tp)], res)
                    } else if *a == highest_tp {
                        transmission_ranges_to_result(tmp_group.clone(), vec![Single(*a)], res)
                    }
                }
            }
        }
        self.sats.clear();
    }

    pub fn release(self: &mut Self, up_to: usize, group: Vec<Constant>, res: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
        let has_group_variables = !group.is_empty();
        let mut index: Option<usize> = None;
        let mut special_case: Option<SpecialCase> = None;

        for (i, aggr_inf) in self.sats.iter().enumerate() {
            match aggr_inf {
                Point(a, _) if *a <= up_to => index = Some(i),
                Point(_, _) => break,
                Interval(_, b, _) if *b <= up_to => index = Some(i),
                Interval(a, b, _) if up_to < *b && up_to >= *a => {
                    index = Some(i);
                    special_case = Some(SpecialCase::IntervalCase);
                    break;
                }
                Interval(_, _, _) => break,
                InfInterval(a, _) if *a <= up_to => {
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
                None => { ..ind+1 }
                Some(SpecialCase::InfIntervalCase) => {
                    if let Some(InfInterval(a, agg)) = self.sats.get_mut(ind) {
                        let new_elem = if *a+1 == up_to {
                            RPoint(*a, agg.extract(), agg.remained_default())
                        } else {
                            if *a == up_to {
                                RPoint(*a,  agg.extract(), agg.remained_default())
                            } else {
                                RInterval(*a, up_to, agg.extract())
                            }
                        };

                        tail.push(new_elem);
                        *self.sats.get_mut(ind).unwrap() = InfInterval(up_to+1, agg.clone());
                    }
                    ..ind
                }
                Some(SpecialCase::IntervalCase) => {
                    if let Some(Interval(a, b, agg)) = self.sats.get_mut(ind) {
                        let new_elem = if *a+1 == up_to {
                            RPoint(*a, agg.extract(), agg.remained_default())
                        } else {
                            if *a == up_to { RPoint(*a,  agg.extract(), agg.remained_default()) } else {
                                RInterval(*a, up_to, agg.extract())
                            }
                        };

                        tail.push(new_elem);
                        *self.sats.get_mut(ind).unwrap() = if up_to+1 == *b {
                            Point(*b, agg.clone())
                        } else {
                            Interval(up_to+1, *b, agg.clone())
                        };
                    }
                    ..ind
                }
            };

            let mut tmp_group = Vec::with_capacity(group.len()+1);
            tmp_group.push(Int(0));
            tmp_group.extend(group.clone());
            for aggr in self.sats.drain(tmp_range) {
                match aggr {
                    Point(a, mut agg) => {
                        if !(has_group_variables && agg.remained_default()) {
                            tmp_group.insert(0,agg.extract());
                            transmission_ranges_to_result(tmp_group.clone(), vec![Single(a)], res)
                        }
                    }
                    Interval(a, b, mut agg) => {
                        tmp_group.insert(0, agg.extract());
                        transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(a, b)], res)
                    }
                    _ => {}
                }
            }

            for aggr in tail {
                match aggr {
                    RPoint(a,agg, is_default) => {
                        if !(has_group_variables && is_default) {
                            tmp_group.insert(0,agg);
                            transmission_ranges_to_result(tmp_group.clone(), vec![Single(a)], res);
                        }
                    }
                    RInterval(a, b, mut agg) => {
                        tmp_group.insert(0,agg);
                        transmission_ranges_to_result(tmp_group.clone(), vec![Multiple(a, b)], res)
                    }
                    _ => {}
                }
            }
        }
    }
}


fn merge_intervals(sats: &mut Vec<AggrInterval>, cst: Constant, r: TransmissionRange) -> Vec<AggrInterval> {
    let mut res = Vec::with_capacity(sats.len() + 2);
    let (start, end) = (r.start(), r.end());

    if sats.len() > 1 {
        match sats.remove(0) {
            Point(a, mut agg) => {
                agg.add_cst(cst.clone());
                res.push(Point(a, agg))
            }
            Interval(a, b, mut agg) => {
                if a == start {
                    agg.add_cst(cst.clone());
                    res.push(Interval(a, b, agg));
                } else { // a < start
                    if a+1 == b {
                        res.push(Point(a, agg.clone()));
                        agg.add_cst(cst.clone());
                        res.push(Point(b, agg));
                    } else {
                        if a+1 == start {
                            res.push(Point(a, agg.clone()));
                            agg.add_cst(cst.clone());
                            res.push(Interval(start, b,agg));
                        } else {
                            res.push(Interval(a, start-1, agg.clone()));
                            agg.add_cst(cst.clone());
                            res.push(Interval(start, b, agg));
                        }
                    }
                }
            }
            _ => unreachable!("thought to be")
        }

        for mut interval in sats.drain(..sats.len().saturating_sub(1)) {
            match interval {
                Point(a, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Point(a, agg));
                }
                Interval(a, b, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Interval(a, b, agg));
                }
                _ => unreachable!("thought to be")
            }
        }

        if let Some(interval) = sats.pop() {
            match interval {
                Point(a, mut agg) => {
                    agg.add_cst(cst.clone());
                    res.push(Point(a, agg))
                }
                Interval(a, b, mut agg) => {
                    if end == b {
                        agg.add_cst(cst.clone());
                        res.push(Interval(a, b, agg))
                    } else if end + 1 == b {
                        let val = Point(b, agg.clone());
                        agg.add_cst(cst.clone());
                        if a+1 == b {
                            res.push(Point(a, agg));
                        } else {
                            res.push(Interval(a, end, agg));
                        }
                        res.push(val);
                    } else {
                        if end == a {
                            let val = if a+1 == b {
                                Point(b, agg.clone())
                            } else {
                                Interval(end+1, b, agg.clone())
                            };
                            agg.add_cst(cst.clone());
                            res.push(Point(a, agg));
                            res.push(val);
                        } else { // a < end && end < b
                            let val = Interval(end + 1, b, agg.clone());
                            agg.add_cst(cst.clone());
                            res.push(Interval(a, end, agg));
                            res.push(val);
                        }
                    }
                }
                InfInterval(a, mut agg) => {
                    let old = agg.clone();
                    if end == a {
                        agg.add_cst(cst.clone());
                        res.push(Point(a, agg));
                        res.push(InfInterval(a+1, old))
                    } else {
                        agg.add_cst(cst.clone());
                        res.push(Interval(a, end, agg));
                        res.push(InfInterval(end+1, old))
                    }
                }
            }
        }
    } else {
        match sats.remove(0) {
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
                    let val = if end+1 == b {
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
                    if start == end {
                        res.push(Point(start, aggr));
                    } else {
                        res.push(Interval(start, end, aggr));
                    }

                    if end+1==b {
                        res.push(Point(b, old.clone()));
                    } else {
                        res.push(Interval(end+1, b, old.clone()));
                    }
                }
            }
            InfInterval(b, mut aggr) => {
                if b < start {
                    let old = aggr.clone();
                    if b+1==start {
                        res.push(Point(b, aggr.clone()));
                    } else {
                        res.push(Interval(b, start-1, aggr.clone()));
                    }

                    aggr.add_cst(cst.clone());
                    if start == end {
                        res.push(Point(start, aggr));
                    } else {
                        res.push(Interval(start, end, aggr));
                    }
                    res.push(InfInterval(end+1, old));
                } else {
                    let old = aggr.clone();
                    aggr.add_cst(cst.clone());
                    if b == end {
                        res.push(Point(b, aggr));
                    } else {
                        res.push(Interval(b, end, aggr));
                    }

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


#[cfg(test)]
mod test {
    use std::collections::{HashMap, VecDeque};
    use itertools::Itertools;
    use crate::operators::data_structures::aggregations::aggregation_sequence::{AggregationSeqs, AggrInterval};
    use crate::operators::data_structures::aggregations::aggregation_sequence::AggrInterval::{InfInterval, Interval, Point};
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::{TransmissionRange, TransmissionType, Valuation};

    #[allow(unused)]
    fn debug_printer(v: &mut Vec<AggrInterval>) -> String {
        let x = v.iter_mut().map(|a| {
            match a {
                Point(a, b) => format!("({} -> {a})", b.extract()),
                Interval(a, b, c) => format!("({} -> {}..{})", c.extract(), a, b),
                InfInterval(a, b) => format!("({} -> {}..inf)", b.extract(), a)
            }
        }).collect::<Vec<String>>();

        x.join(", ")
    }

    #[allow(unused)]
    fn debug_result(v: &mut Vec<AggrInterval>) -> TransmissionType {
        v.iter_mut().map(|a| {
            match a {
                Point(a, b) => (vec![b.extract()], vec![Single(*a)]),
                Interval(a, b, c) => (vec![c.extract()], vec![Multiple(*a, *b)]),
                InfInterval(a, b) => (vec![b.extract()], vec![Single(*a)])
            }
        }).collect()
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
            (Int(30), vec![15..23])
        ];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = AggregationSeqs::init(Int(0), AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges.clone());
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
            (Int(30), vec![15..23])
        ];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = AggregationSeqs::init(Int(0), AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges.clone());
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

        let vals = vec![
            (Int(30), vec![0..1])
        ];

        let mut i = 1usize;
        for settings in vals.iter().permutations(vals.len()) {
            println!("\n======================================\n");
            println!("Iteration {:?}", i);
            let mut aggreg = AggregationSeqs::init(Int(0), AggFunc::Sum);
            for (val, ranges) in settings {
                aggreg.insert(val.clone(), ranges.clone());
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
            (Int(30), vec![15..23])
        ];

        let mut aggreg = AggregationSeqs::init(Int(0), AggFunc::Sum);
        for (val, ranges) in vals {
            aggreg.insert(val.clone(), ranges.clone());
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

        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::new();
        aggreg.release(10usize, vec![Int(42)], &mut res);
        assert_eq!(correct1, debug_result(&mut aggreg.sats));
        println!("{:?}", res);


        let correct1 = vec![
            (vec![Int(0)], vec![Single(28)]),
        ];
        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::new();
        aggreg.release(27usize, vec![Int(42)], &mut res);
        assert_eq!(correct1, debug_result(&mut aggreg.sats));
        println!("{:?}", res);
    }
}