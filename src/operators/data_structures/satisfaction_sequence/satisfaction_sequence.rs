use std::cmp::{max,min};
use std::ops::Range;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::AdjResultInsert::{NoResult, NormalResult, OverlapResult};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::SatsIntervals::{Interval, Literal};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::InsertPlacing::{Ignore, Inside, LowerBorder};
use crate::types::TransmissionRange;

#[derive(Debug)]
enum IntervalRelationsship {
    FullExtension, LeftExtension, RightExtension, Less, Equal, Greater
}

fn relation(new: SatsIntervals, old: SatsIntervals) -> IntervalRelationsship {
    //println!("Relation\n   ==> new {:?}    old {:?}", new, old);
    match old {
        Literal(a) => {
            return match new {
                Literal(x) => {
                    if x+1 == a {
                        IntervalRelationsship::LeftExtension
                    } else if a+1 == x {
                        IntervalRelationsship::RightExtension
                    } else if x < a {
                        IntervalRelationsship::Less
                    } else if x == a {
                        IntervalRelationsship::Equal
                    } else {
                        IntervalRelationsship::Greater
                    }
                }
                Interval(x, y) => {
                    if x < a && a < y {
                        IntervalRelationsship::FullExtension
                    } else if y+1 == a || (a > x && a <= y) {
                        IntervalRelationsship::LeftExtension
                    } else if a+1 == x || (x >= a && a < y) {
                        IntervalRelationsship::RightExtension
                    } else if y < a {
                        IntervalRelationsship::Less
                    } else if a < x {
                        IntervalRelationsship::Greater
                    } else {
                        IntervalRelationsship::Equal
                    }
                }
            }
        }
        Interval(a, b) => {
            return match new {
                Literal(x) => {
                    if x == a || x+1 == a {
                        IntervalRelationsship::LeftExtension
                    } else if b == x || b+1 == x {
                        IntervalRelationsship::RightExtension
                    } else if x < a {
                        IntervalRelationsship::Less
                    } else if b > x {
                        IntervalRelationsship::Greater
                    } else {
                        IntervalRelationsship::Equal
                    }
                }
                Interval(x, y) => {
                    if x < a && y > b {
                        IntervalRelationsship::FullExtension
                    } else if y == a || y+1 == a || (y >= a && y < b) {
                        IntervalRelationsship::LeftExtension
                    } else if b == x || b+1 == x || (x >= a && b < y) {
                        IntervalRelationsship::RightExtension
                    } else if x > b {
                        IntervalRelationsship::Greater
                    } else if y < a {
                        IntervalRelationsship::Less
                    } else {
                        IntervalRelationsship::Equal
                    }
                }
            }
        }
    }
}



fn merge_left(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> (usize, Range<usize>) {
    // if exists merge pred but will modify index ...
    if index > 0 {
        let pred = olds[index-1];
        if pred.get_up()+1 == new.get_low() || pred.get_up() >= new.get_low() {
            let succ = olds.remove(index);
            let range = new.get_low()..succ.get_low();
            olds[index-1] = succ.set_low(pred.get_low());
            (index-1, range)
        } else {
            let old = olds.get(index).unwrap();
            let range = new.get_low()..old.get_low();
            olds[index] = old.set_low(new.get_low());
            (index, range)
        }
    } else {
        let old = olds.get(index).unwrap();
        let range = new.get_low()..old.get_low();
        olds[index] = old.set_low(new.get_low());
        (index, range)
    }
}

fn remove_loop(new_highest: usize, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<SatsIntervals> {
    let mut running_index = index+1;
    let mut remove_index = Vec::new();
    while running_index < olds.len() {
        if let Some(tmp_intervals) = olds.get(running_index) {
            let bordering = new_highest+1 == tmp_intervals.get_low();
            let left_overlap = new_highest >= tmp_intervals.get_low();
            let right_overlap = tmp_intervals.get_up() <= new_highest;
            if bordering || left_overlap || right_overlap { remove_index.push(running_index) } else { break }
        } else { break }
        running_index += 1;
    }

    let mut off_set = 0usize;
    let mut remove_stack = Vec::with_capacity(remove_index.len());
    for rm_ind in remove_index {
        remove_stack.push(olds.remove(rm_ind-off_set));
        off_set += 1;
    }

    remove_stack
}

fn merge_right(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    //println!("MERGE Right\n  => new {:?}\n  => olds {:?}\n  => index {:?}", new, olds, index);
    let mut result_ranges = Vec::new();
    let new_highest = new.get_up();
    let mut old_highest = olds[index].get_up();

    let remove_stack = remove_loop(new_highest, olds, index);
    //println!("new high {:?}\nold high {:?}\nRemove stack {:?}", new_highest, old_highest, remove_stack);
    if !remove_stack.is_empty() {
        for remove in remove_stack {
            match remove {
                Literal(a) => {
                    result_ranges.push(old_highest+1..a);
                    old_highest = a;
                }
                Interval(a, b) => {
                    result_ranges.push(old_highest+1..a);
                    old_highest = b;
                }
            }
        }
    }

    result_ranges.push(old_highest+1..new_highest+1);

    if let Some(tmp) = olds.get(index) {
        olds[index] = tmp.set_up(max(old_highest, new_highest))
    }

    result_ranges
}

fn merge_full(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut result_ranges = Vec::new();
    let (index, res) = merge_left(new, olds, index);
    result_ranges.push(res);

    let mut res = merge_right(new, olds, index);
    result_ranges.append(&mut res);

    result_ranges
}



fn join_left(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut results = Vec::new();
    results.push(overlap(new, olds[index]));

    if index != 0 {
        let lowest = new.get_low();
        let mut running_index = index-1;
        loop {
            if let Some(pred) = olds.get(running_index) {
                if pred.get_up() < lowest { break } else {
                    if pred.get_low() >= lowest {
                        // last relevant element
                        results.push(overlap(new, pred.clone()));
                        break
                    } else {
                        results.push(pred.intervals_to_ranges());
                    }
                }
            } else { break }
            if running_index == 0 { break }
            running_index -= 1;
        }
    }
    results.reverse();
    results
}

fn collect_right(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let highest = new.get_up();
    let mut running_index = index+1;
    let mut results = Vec::new();
    loop {
        if let Some(succ) = olds.get(running_index) {
            if highest < succ.get_low() { break } else {
                if succ.get_up() >= highest {
                    results.push(overlap(new, succ.clone()));
                    break
                } else {
                    results.push(succ.intervals_to_ranges());
                }
            }
        } else { break }
        running_index += 1;
    }
    results
}

fn join_right(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut results = Vec::new();
    results.push(overlap(new, olds[index]));
    let mut res = collect_right(new, olds, index);
    results.append(&mut res);
    res

}

fn join_full(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut results = join_left(new, olds, index);
    let mut res = collect_right(new, olds, index);
    results.append(&mut res);
    results
}



#[derive(Debug)]
enum AdjOrdering {
    Less, Identical, Overlapping, Greater
}

#[derive(Debug)]
enum JoinAdjOrdering {
    Less, Identical, Inside, LeftOverlapping, RightOverlapping, FullOverlapping, Greater
}

// the overlapping condition in join excludes bordering
pub fn compare_join_adj(existing_interval : &SatsIntervals, new_interval : SatsIntervals) -> JoinAdjOrdering {
    //println!("   ==> new {:?}     old {:?}", new_interval, existing_interval);
    match existing_interval {
        Literal(ex) => {
            match new_interval {
                Literal(a) => if *ex == a { JoinAdjOrdering::Identical } else if a < *ex { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
                Interval(a, b) => if *ex >= a && *ex <= b {
                    JoinAdjOrdering::FullOverlapping
                } else if b < *ex { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
            }
        }
        Interval(low, up) => {
            match new_interval {
                Literal(a) => {
                    if a >= *low && a <= *up {
                        JoinAdjOrdering::Inside
                    } else if a < *low { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
                }

                Interval(a, b) => if *low == a && b == *up {
                    JoinAdjOrdering::Identical
                } else if !(max(*low,a)..min(*up,b)+1).is_empty() {
                    if a < *low && b < *up {
                        JoinAdjOrdering::LeftOverlapping
                    } else if b > *up && *low > a {
                        JoinAdjOrdering::RightOverlapping
                    } else {
                        JoinAdjOrdering::FullOverlapping
                    }
                } else if b < *low { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
            }
        }
    }
}


pub fn compare_insert_adj(existing_interval : &SatsIntervals, new_interval : SatsIntervals) -> AdjOrdering {
    //println!("   ==> new {:?}     old {:?}", new_interval, existing_interval);
    match existing_interval {
        Literal(ex) => {
            match new_interval {
                Literal(a) => if a+1 == *ex || *ex+1 == a {
                    AdjOrdering::Overlapping
                } else if a < *ex {
                    AdjOrdering::Less
                } else if a > *ex {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                },
                Interval(a, b) => if (*ex >= a && *ex <= b) || b+1 == *ex || *ex+1 == a  {
                    AdjOrdering::Overlapping
                } else if b < *ex {
                    AdjOrdering::Less
                } else if *ex < a {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
            }
        }
        Interval(low, up) => {
            match new_interval {
                Literal(a) => if a+1==*low || *up+1==a {
                    AdjOrdering::Overlapping
                } else if a < *low {
                    AdjOrdering::Less
                } else if *up < a {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
                Interval(a, b) => if (*low <= b && a <= *up) || b+1 == *low || up+1 == a {
                    AdjOrdering::Overlapping
                } else if b < *low {
                    AdjOrdering::Less
                } else if *up < a {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
            }
        }
    }
}

#[derive(Debug)]
enum AdjResultJoin {
    OverlapResult(OverlapType), Identical, NoResult,
}

#[derive(Debug)]
enum OverlapType {
    Inside(usize), LeftOverlapping(usize), RightOverlapping(usize), FullOverlapping(usize)
}

fn find_join_index_inner(tmp : &Vec<SatsIntervals>, k: SatsIntervals) -> AdjResultJoin {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        match compare_join_adj(&tmp[mid as usize], k) {
            JoinAdjOrdering::Less => {end = mid - 1; }
            JoinAdjOrdering::Identical => {return AdjResultJoin::Identical; }
            JoinAdjOrdering::Inside => {return AdjResultJoin::OverlapResult(OverlapType::Inside(mid as usize))}
            JoinAdjOrdering::LeftOverlapping => {return AdjResultJoin::OverlapResult(OverlapType::LeftOverlapping(mid as usize));}
            JoinAdjOrdering::RightOverlapping => {return AdjResultJoin::OverlapResult(OverlapType::RightOverlapping(mid as usize));}
            JoinAdjOrdering::FullOverlapping => {return AdjResultJoin::OverlapResult(OverlapType::FullOverlapping(mid as usize));}
            JoinAdjOrdering::Greater => {start = mid + 1; }
        }
    }
    return AdjResultJoin::NoResult;
}

#[derive(Debug)]
enum JoinPlacing { Ignore, Identical, Overlap(OverlapType), }

// option is not expressive enough since overlapping should not be incremented by 0, but remain the same
fn find_join_index(tmp : &Vec<SatsIntervals>, k: SatsIntervals) -> JoinPlacing {
    match find_join_index_inner(tmp, k) {
        AdjResultJoin::OverlapResult(overlap_type) => JoinPlacing::Overlap(overlap_type),
        AdjResultJoin::Identical => JoinPlacing::Identical,
        AdjResultJoin::NoResult => JoinPlacing::Ignore
    }
}


enum AdjResultInsert {
    NoResult, OverlapResult(i64), NormalResult(i64)
}

fn find_insert_index_inner(tmp : &Vec<SatsIntervals>, k: SatsIntervals) -> AdjResultInsert {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        match compare_insert_adj(&tmp[mid as usize], k) {
            AdjOrdering::Less => {end = mid - 1; }
            AdjOrdering::Identical => {return NoResult; }
            AdjOrdering::Overlapping => {return OverlapResult(mid);}
            AdjOrdering::Greater => {start = mid + 1; }
        }
    }
    return NormalResult(end);
}

#[derive(Debug)]
enum InsertPlacing {
    Ignore, LowerBorder, Inside(usize), UpperBorder
}

// option is not expressive enough since overlapping should not be incremented by 0, but remain the same
fn find_insert_index(tmp : &Vec<SatsIntervals>, k: SatsIntervals) -> InsertPlacing {
    match find_insert_index_inner(tmp, k) {
        NormalResult(index) => {
            if index == -1 {
                LowerBorder
            } else if (index + 1) as usize >= tmp.len() {
                InsertPlacing::UpperBorder
            } else { Inside((index + 1) as usize) }
        }
        OverlapResult(ind) => { Inside(ind as usize) }
        NoResult => { Ignore }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum SatsIntervals {
    Literal(usize), Interval(usize, usize),
}

impl SatsIntervals {
    fn set_low(self: Self, a: usize) -> SatsIntervals {
        match self {
            Literal(b) | Interval(_, b) => { if a == b { Literal(b) } else { Interval(a,b) } }
        }
    }

    fn set_up(self: Self, b: usize) -> SatsIntervals {
        match self {
            Literal(a) | Interval(a, _) => { if a == b {Literal(a)} else {Interval(a,b)} }
        }
    }

    fn get_low(self: Self) -> usize {
        match self { Literal(a) | Interval(a, _) => {a} }
    }

    fn get_up(self: Self) -> usize {
        match self { Literal(b) | Interval(_, b) => {b} }
    }

    fn intervals_to_ranges(self: Self) -> Range<usize> {
        self.get_low()..self.get_up()+1
    }

    fn is_literal(self: Self) -> bool {
        if let Literal(_) = self { true } else { false }
    }

    fn is_interval(self: Self) -> bool {
        !self.is_literal()
    }
}

pub struct SatisfactionSequenceData {
    satisfactions: Vec<SatsIntervals>,
    min: usize,
    max: usize
}

pub fn init_satisfaction_sequence() -> Box<dyn SatisfactionSequence> {
    Box::new(SatisfactionSequenceData { satisfactions: vec![], min: 0, max: 0, })
}

// store all satisfactions in a vector similar to partial sequence
// but with the support of set operations, to use in merged operations
pub trait SatisfactionSequence {
    fn insert(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange>;

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn anti_join(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange>;

    // could be refined with enum type complete | partially | not
    fn contains_range(self: &mut Self, to_find: Vec<Range<usize>>) -> bool;
    fn contains_time_point(self: &mut Self, to_find: usize) -> bool;


    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> bool;
}

impl SatisfactionSequence for SatisfactionSequenceData {
    fn insert(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        if ranges.is_empty() { return vec![] }
        // assumes ranges to be:
        //   sorted
        //   no duplicates
        //   adjacent ranges are merged

        let mut new_elems = Vec::new();
        let range_iter = if self.satisfactions.is_empty() {
            if let Some(new_min) = ranges.first() { self.min = new_min.start(); }
            if let Some(new_max) = ranges.last() { self.max = new_max.end() }
            self.satisfactions.push(ranges[0].clone().transmission_range_to_intervals());
            new_elems.push(ranges[0].clone());
            ranges.iter().skip(1)
        } else {
            if let Some(new_min) = ranges.first() { self.min = min(self.min, new_min.start()) };
            if let Some(new_max) = ranges.last()  { self.max = max(self.max, new_max.end()) }
            ranges.iter().skip(0)
        };


        for range in range_iter.into_iter() {
            // find next and check successor
            //println!("Range {:?} ==> {:?}", range, find_index(&self.satisfactions, range.start));
            let new = range.clone().transmission_range_to_intervals();
            //println!("\ninsert new {:?}\n into {:?}\n  {:?}", new, self.satisfactions, find_index_adj(&self.satisfactions, new));
            match find_insert_index(&self.satisfactions, new) {
                LowerBorder => {
                    //println!("Lower");
                    self.satisfactions.insert(0, new);
                    new_elems.push(range.clone());
                }
                InsertPlacing::UpperBorder => {
                    //println!("Upper");
                    self.satisfactions.push(new);
                    new_elems.push(range.clone());
                }
                Inside(adj_index) => {
                    //println!("Relation {:?}", relation(new,self.satisfactions[adj_index]));
                    let tmp_res = match relation(new,self.satisfactions[adj_index]) {
                        IntervalRelationsship::FullExtension => {
                            //println!("full {:?}", new);
                            merge_full(new, &mut self.satisfactions, adj_index)
                        }
                        IntervalRelationsship::LeftExtension => {
                            //println!("left {:?}", new);
                            vec![merge_left(new, &mut self.satisfactions, adj_index).1]
                        }
                        IntervalRelationsship::RightExtension => {
                            //println!("right {:?}", new);
                            merge_right(new, &mut self.satisfactions, adj_index)
                        }
                        IntervalRelationsship::Less => {
                            //println!("less {:?}", new);
                            self.satisfactions.insert(adj_index, new);
                            vec![range.start()..range.end()+1]
                        }
                        // Equal will be ignored since it is already accounted for.
                        // Each element that is greater than the predecessor but not the UpperBound will be
                        // less or extending the successor
                        _ => {vec![]}
                    };
                    let mut res = ranges_to_transmission_range(tmp_res);
                    if !res.is_empty() { new_elems.append(&mut res) }
                }
                Ignore => { }
            }
            //println!("after {:?}", self.satisfactions);
        }

        //println!("  new_elems {:?}", new_elems);
        return new_elems
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // duplicate free an sorted ranges
        // find all elements that are in the ranges and the data structure
        let mut results : Vec<TransmissionRange> = Vec::new();
        for range in ranges {
            if range.start() > self.max || range.end() <= self.min { continue }
            let interval = range.clone().transmission_range_to_intervals();

            //println!("Join range {:?}\nResults before {:?}", range, results);
            match find_join_index(&self.satisfactions, interval) {
                JoinPlacing::Identical => { results.push(range.clone()); }
                JoinPlacing::Overlap(overlap_type) => {
                    let tmp_res = match overlap_type {
                        OverlapType::Inside(ind) => {
                            vec![overlap(interval, self.satisfactions[ind])]
                        }
                        OverlapType::LeftOverlapping(ind) => {
                            //println!("  Left join");
                            join_left(interval, &mut self.satisfactions, ind)
                        }
                        OverlapType::FullOverlapping(ind) => {
                            //println!("  Full join");
                            join_full(interval, &mut self.satisfactions, ind)
                        }
                        OverlapType::RightOverlapping(ind) => {
                            //println!("  Right join");
                            join_right(interval, &mut self.satisfactions, ind)
                        }
                    };
                    let mut res = ranges_to_transmission_range(tmp_res);
                    if !res.is_empty() { results.append(&mut res) }
                }
                JoinPlacing::Ignore => {}
            } //println!("After Results {:?}\n", results);
        }
        results
    }

    fn anti_join(self: &mut Self, _ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        //call join get the join result, then do set minus, ranges - join_res
        todo!()
    }

    fn contains_range(self: &mut Self, _to_find: Vec<Range<usize>>) -> bool {
        todo!()
    }

    fn contains_time_point(self: &mut Self, to_find: usize) -> bool {
        if to_find < self.min || to_find > self.max { false } else {
            match find_join_index(&self.satisfactions, Literal(to_find)) {
                JoinPlacing::Identical | JoinPlacing::Overlap(_) => { true }
                JoinPlacing::Ignore => { false }
            }
        }
    }

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> bool{
        let index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.get_low() { break } else {
                    if elem.get_up() < inclusive_cut_off {
                        let _ = self.satisfactions.remove(index);
                    } else {
                        if elem.get_low() > inclusive_cut_off {
                            break
                        } else {
                            if elem.is_literal() {
                                let _ = self.satisfactions.remove(index);
                                break
                            } else {
                                if inclusive_cut_off+1 <= elem.get_up() {
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off+1);
                                } else {
                                    let _ = self.satisfactions.remove(index);
                                }
                                break
                            }
                        }
                    }
                }
            } else { break }
        }

        if self.satisfactions.is_empty() {
            self.max = usize::MIN;
            self.min = usize::MAX;
        } else {
            self.min = self.satisfactions[0].get_low();
        }

        self.satisfactions.is_empty()
    }
}

fn ranges_to_transmission_range(vec: Vec<Range<usize>>) -> Vec<TransmissionRange> {
    vec.iter().flat_map(|x| { range_to_transmission_range(x) }).collect()
}

fn range_to_transmission_range(x: &Range<usize>) -> Option<TransmissionRange> {
    if x.start >= x.end { None } else if x.start+1 == x.end {
        Some(TransmissionRange::Single(x.start))
    } else {
        Some(TransmissionRange::Multiple((x.start, x.end-1)))
    }
}

fn overlap(join: SatsIntervals, existing: SatsIntervals) -> Range<usize> {
    match join {
        Literal(a) => { a..a+1 }
        Interval(low, up) => {
            match existing {
                Literal(a) => { a..a+1 }
                Interval(a, b) => { max(low,a)..min(up,b)+1 }
            }
        }
    }
}

fn range_to_intervals(interval: &Range<usize>) -> SatsIntervals {
    if interval.start == interval.end { Literal(interval.start) } else {
        if interval.start == interval.end-1 { Literal(interval.start) } else { Interval(interval.start, interval.end-1) }
    }
}




#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::SatsIntervals::{Interval, Literal};
    use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{SatisfactionSequenceData, SatisfactionSequence, range_to_transmission_range};
    use crate::types::TransmissionRange;

    fn range_to_tr(x: Vec<Range<usize>>) -> Vec<TransmissionRange> {
        x.iter().flat_map(|x| range_to_transmission_range(x)).collect()
    }

    #[test]
    fn contains_time_point_test() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

        assert_eq!(x.contains_time_point(0), true);
        assert_eq!(x.contains_time_point(3), false);

        assert_eq!(x.contains_time_point(8), true);
        assert_eq!(x.contains_time_point(11), false);

        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![1..3, 4..6, 8..11]));

        assert_eq!(x.contains_time_point(0), false);
        assert_eq!(x.contains_time_point(1), true);
        assert_eq!(x.contains_time_point(3), false);

        assert_eq!(x.contains_time_point(8), true);
        assert_eq!(x.contains_time_point(11), false);
    }


    #[test]
    fn insert_property_test_1() {
        let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 8..11];
        let correct_state = vec![Interval(0,2), Interval(4,5), Interval(8,10)];
        let correct_output: Vec<usize> = vec![0,1,2,4,5,8,9,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 10);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_2() {
        let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 2..11];
        let correct_state = vec![Interval(0,10)];
        let correct_output: Vec<usize> = vec![0,1,2,3,4,5,6,7,8,9,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 10);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_3() {
        let items: Vec<Range<usize>> = vec![0..1, 2..3, 4..5, 6..7, 8..9];
        let correct_state = vec![Literal(0), Literal(2), Literal(4), Literal(6), Literal(8)];
        let correct_output: Vec<usize> = vec![0,2,4,6,8];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 8);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_4() {
        let items: Vec<Range<usize>> = vec![0..1, 1..2, 2..3, 3..4, 4..5, 5..6];
        let correct_state = vec![Interval(0,5)];
        let correct_output: Vec<usize> = vec![0,1,2,3,4,5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_5() {
        let items: Vec<Range<usize>> = vec![0..2, 2..4, 4..6];
        let correct_state = vec![Interval(0,5)];
        let correct_output: Vec<usize> = vec![0,1,2,3,4,5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }


    #[test]
    fn insert_batch_property_test() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..2, 2..3, 4..6]];
        let correct_state = vec![Interval(0,2), Interval(4,5)];
        let correct_output: Vec<usize> = vec![0,1,2,4,5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_batch_property_test_1() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..2, 2..3, 4..6], vec![8..9], vec![7..12, 14..15]];
        let correct_state = vec![Interval(0,2), Interval(4,5), Interval(7,11), Literal(14)];
        let correct_output: Vec<usize> = vec![0,1,2,4,5,7,8,9,10,11,14];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 14);
            c += 1;
        }
    }


    #[test]
    fn property_join() {
        let items: Vec<Range<usize>> = vec![0..5, 5..11];
        let correct_output: Vec<usize> = vec![0,1,2,4,5,8,9,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_1() {
        let items: Vec<Range<usize>> = vec![0..4, 10..11, 14..20];
        let correct_output: Vec<usize> = vec![0,1,2,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_2() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..4, 10..11], vec![12..20]];
        let correct_output: Vec<usize> = vec![0,1,2,10,12];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_3() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![3..4, 11..12], vec![13..20]];
        let correct_output: Vec<usize> = vec![];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.satisfactions = vec![Interval(0,2), Interval(4,5), Interval(8,10), Literal(12)];

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }


    #[test]
    fn clean_up_test() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));
        assert_eq!(x.min, 0);
        assert_eq!(x.max, 12);

        x.clean_up_to(12);
        assert_eq!(x.satisfactions, vec![]);
        assert_eq!(x.min, usize::MAX);
        assert_eq!(x.max, usize::MIN);
    }

    #[test]
    fn clean_up_test_1() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));
        assert_eq!(x.min, 0);
        assert_eq!(x.max, 12);

        x.clean_up_to(9);
        assert_eq!(x.satisfactions, vec![Literal(10), Literal(12)]);
        assert_eq!(x.min, 10);
        assert_eq!(x.max, 12);
    }

    #[test]
    fn clean_up_test_2() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));
        assert_eq!(x.min, 0);
        assert_eq!(x.max, 12);

        x.clean_up_to(2);
        assert_eq!(x.satisfactions, vec![Interval(4,5), Interval(8, 10), Literal(12)]);
        assert_eq!(x.min, 4);
        assert_eq!(x.max, 12);
    }
}