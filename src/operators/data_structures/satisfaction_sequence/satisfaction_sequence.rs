use std::cmp::{max, Ordering};
use std::cmp::Ordering::{Equal, Greater, Less};
use std::ops::Range;
use itertools::Itertools;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::AdjResult::{NoResult, NormalResult, OverlapResult};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::Intervals::{Interval, Literal};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::Placing::{Ignore, Inside, LowerBorder};


// answer in which relation a new element is to a existing element
// the new element is either

//   full_extension  : new.low < old.low && old.up < new.up
//   left_extension  : new.up+1 == old.low
//   right_extension : old.up+1 == new.low
//   strictly less   : new < old (extension handles adjacent)
//   greater         : new > old (extension handles adjacent)
//   Equal           : old.low >= new <= old.up (hence already existing)
enum IntervalRelationsship {
    FullExtension,
    LeftExtension,
    RightExtension,
    Less,
    Equal,
    Greater
}

fn merge_left(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Range<usize> {
    let old = olds.get(index).unwrap();
    let range = new.get_low()..old.get_low();
    olds[index] = old.set_low(new.get_low());
    range
}

fn remove_loop(new_highest: usize, olds: &mut Vec<Intervals>, index: usize) -> Vec<Intervals> {
    let mut running_index = index+1;
    let mut remove_index = Vec::new();
    while running_index < olds.len() {
        if let Some(tmp_intervals) = olds.get(running_index) {
            if tmp_intervals.get_up() <= new_highest { remove_index.push(running_index) } else { break }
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

fn merge_right(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Vec<Range<usize>> {
    let mut result_ranges = Vec::new();
    let new_highest = new.get_up();

    println!("olds {:?}", olds);

    let mut old_highest = olds[index].get_up();

    let remove_stack = remove_loop(new_highest, olds, index);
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
    } else {
        result_ranges.push(old_highest+1..new_highest+1);
    }

    if let Some(tmp) = olds.get(index) {
        println!("   tmp {:?}", tmp);
        olds[index] = tmp.set_up(max(old_highest, new_highest))
    }

    result_ranges
}

fn merge_full(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Vec<Range<usize>> {
    let mut result_ranges = Vec::new();
    let res = merge_left(new, olds, index);
    result_ranges.push(res);

    let mut res = merge_right(new, olds, index);
    result_ranges.append(&mut res);

    result_ranges
}

fn relation(new: Intervals, old: Intervals) -> IntervalRelationsship {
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
                    if x+1 == a {
                        IntervalRelationsship::LeftExtension
                    } else if b+1 == x {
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
                    } else if y+1 == a || (y >= a && y < b) {
                        IntervalRelationsship::LeftExtension
                    } else if b+1 == x || (x <= b && x < a) {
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

pub fn compare(interval : &Intervals, time_point : usize) -> Ordering {
    match interval {
        Interval(a, b) => if time_point < *a { Less } else if time_point > *b { Greater } else { Equal },
        Literal(a) => if time_point < *a { Less } else if time_point > *a { Greater } else { Equal },
    }
}

#[derive(Debug)]
enum AdjOrdering {
    Less,
    Identical,
    Overlapping,
    Greater

}

pub fn compare_adj(existing_interval : &Intervals, new_interval : Intervals) -> AdjOrdering {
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

fn find_index(tmp : &Vec<Intervals>, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        match compare(&tmp[mid as usize], k) {
            Less => { end = mid - 1; }
            Equal => { return mid as usize; }
            Greater => { start = mid + 1; }
        }
    }
    return (end + 1) as usize;
}

enum AdjResult {
    NoResult,
    OverlapResult(i64),
    NormalResult(i64)
}

fn find_index_inner(tmp : &Vec<Intervals>, k: Intervals) -> AdjResult {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found

        println!("Inside find_index");
        println!("  =>{:?}     {:?}", &tmp[mid as usize], k);
        println!("  =>{:?}", compare_adj(&tmp[mid as usize], k));
        println!("  =>{:?}", mid);
        match compare_adj(&tmp[mid as usize], k) {
            AdjOrdering::Less => {end = mid - 1; }
            AdjOrdering::Identical => {return NoResult; }
            AdjOrdering::Overlapping => {return OverlapResult(mid);}
            AdjOrdering::Greater => {start = mid + 1; }
        }
    }
    return NormalResult(end);
}

#[derive(Debug)]
enum Placing {
    Ignore, // equal
    LowerBorder, // strictly less than min
    Inside(usize),
    UpperBorder // strictly larger then max
}

// option is not expressive enough since overlapping should not be incremented by 0, but remain the same
fn find_index_adj(tmp : &Vec<Intervals>, k: Intervals) -> Placing {
    match find_index_inner(tmp, k) {
        NormalResult(index) => {
            if index == -1 {
                LowerBorder
            } else if (index + 1) as usize >= tmp.len() {
                Placing::UpperBorder
            } else { Inside((index + 1) as usize) }
        }
        OverlapResult(ind) => { Inside(ind as usize) }
        NoResult => { Ignore }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum Intervals {
    Literal(usize),
    Interval(usize, usize),
}

impl Intervals {
    fn set_low(self: Self, a: usize) -> Intervals {
        match self {
            Literal(b) => {Interval(a,b)}
            Interval(_, b) => {Interval(a,b)}
        }
    }

    fn set_up(self: Self, b: usize) -> Intervals {
        match self {
            Literal(a) => {Interval(a,b)}
            Interval(a, _) => {Interval(a,b)}
        }
    }

    fn get_low(self: Self) -> usize {
        match self { Literal(a) | Interval(a, _) => {a} }
    }

    fn get_up(self: Self) -> usize {
        match self { Literal(b) | Interval(_, b) => {b} }
    }
}

pub struct SatisfactionSequenceData {
    satisfactions: Vec<Intervals>,
    min: Option<usize>,
    max: Option<usize>
}

// store all satisfactions in a vector similar to partial sequence
// but with the support of set operations, to use in merged operations
trait SatisfactionSequenceLogic {
    fn insert(self: &mut Self, ranges: Vec<Range<usize>>) -> Vec<Range<usize>>;

    fn join(self: &mut Self, ranges: Vec<Range<usize>>) -> Vec<Range<usize>>;
    fn anti_join(self: &mut Self, ranges: Vec<Range<usize>>) -> Vec<Range<usize>>;

    // could be refined with enum type complete | partially | not
    fn contains_range(self: &mut Self, to_find: Vec<Range<usize>>) -> bool;
    fn contains_time_point(self: &mut Self, to_find: usize) -> bool;


    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize);
}

impl SatisfactionSequenceLogic for SatisfactionSequenceData {
    fn insert(self: &mut Self, ranges: Vec<Range<usize>>) -> Vec<Range<usize>> {
        if ranges.is_empty() { return vec![] }
        // assumes ranges to be:
        //   sorted
        //   no duplicates
        //   adjacent ranges are merged

        if self.satisfactions.is_empty() {
            if let Some(new_min) = ranges.first() { self.min = Some(new_min.start); }
            if let Some(new_max) = ranges.last() { self.max = Some(new_max.end-1) }
            for interval in &ranges {
                self.satisfactions.push(range_to_intervals(interval));
            }
            return ranges
        }

        let mut new_elems = Vec::new();
        for range in ranges {
            // find next and check successor
            //println!("Range {:?} ==> {:?}", range, find_index(&self.satisfactions, range.start));
            let new = range_to_intervals(&range);
            println!("\ninsert new {:?}\n into {:?}", new, self.satisfactions);
            match find_index_adj(&self.satisfactions, new) {
                LowerBorder => {
                    println!("Lower");
                    self.satisfactions.insert(0, new);
                    new_elems.push(range);
                }
                Placing::UpperBorder => {
                    println!("Upper");
                    self.satisfactions.push(new);
                    new_elems.push(range);
                }
                Inside(adj_index) => {
                    match relation(new,self.satisfactions[adj_index]) {
                        IntervalRelationsship::FullExtension => {
                            println!("full {:?}", new);
                            let mut res = merge_full(new, &mut self.satisfactions, adj_index);
                            new_elems.append(&mut res);
                        }
                        IntervalRelationsship::LeftExtension => {
                            println!("left {:?}", new);
                            let res = merge_left(new, &mut self.satisfactions, adj_index);
                            new_elems.push(res);
                        }
                        IntervalRelationsship::RightExtension => {
                            println!("right {:?}", new);
                            let mut res = merge_right(new, &mut self.satisfactions, adj_index);
                            new_elems.append(&mut res);
                        }
                        IntervalRelationsship::Less => {
                            println!("less {:?}", new);
                            self.satisfactions.insert(adj_index, new);
                            new_elems.push(range);
                        }
                        IntervalRelationsship::Greater => {
                            println!("greater {:?}", new);
                            if adj_index >= self.satisfactions.len() {
                                self.satisfactions.push(new);
                                new_elems.push(range);
                            } else {
                                self.satisfactions.insert(adj_index +1, new);
                                new_elems.push(range);
                            }
                        }
                        _ => {}
                    }
                }
                Ignore => {
                    println!("ignore")
                }
            }
            println!("after {:?}", self.satisfactions);
        }

        println!("  new_elems {:?}", new_elems);
        return new_elems
    }

    fn join(self: &mut Self, ranges: Vec<Range<usize>>) -> Vec<Range<usize>> {
        todo!()
    }

    fn anti_join(self: &mut Self, ranges: Vec<Range<usize>>) -> Vec<Range<usize>> {
        todo!()
    }

    fn contains_range(self: &mut Self, to_find: Vec<Range<usize>>) -> bool {
        todo!()
    }

    fn contains_time_point(self: &mut Self, to_find: usize) -> bool {
        todo!()
    }

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) {
        todo!()
    }
}

fn range_to_intervals(interval: &Range<usize>) -> Intervals {
    if interval.start == interval.end { Literal(interval.start) } else {
        if interval.start == interval.end-1 { Literal(interval.start) } else { Interval(interval.start, interval.end-1) }
    }
}





#[test]
fn teste() {
    let mut x = SatisfactionSequenceData { satisfactions: vec![], min: None, max: None, };
    let res = x.insert(vec![0..1]);
    assert_eq!(res, vec![0..1]);
    assert_eq!(x.satisfactions, vec![Literal(0)]);

    let mut x = SatisfactionSequenceData { satisfactions: vec![], min: None, max: None, };
    let res = x.insert(vec![0..4]);
    assert_eq!(res, vec![0..4]);
    assert_eq!(x.satisfactions, vec![Interval(0, 3)]);

    let mut x = SatisfactionSequenceData { satisfactions: vec![], min: None, max: None, };
    let res = x.insert(vec![0..1]);
    assert_eq!(res, vec![0..1]);
    let res1 = x.insert(vec![2..4]);
    assert_eq!(res1, vec![2..4]);
    assert_eq!(x.satisfactions, vec![Literal(0), Interval(2, 3)]);
}

#[test]
fn test1() {
    let mut x = SatisfactionSequenceData { satisfactions: vec![], min: None, max: None, };
    let res = x.insert(vec![0..2]);
    assert_eq!(res, vec![0..2]);
    let res1 = x.insert(vec![2..4]);
    assert_eq!(res1, vec![2..4]);
    assert_eq!(x.satisfactions, vec![Interval(0, 3)]);
}

#[test]
fn xxx() {
    let sats = &vec![Interval(3,5)];
    let x = find_index(sats, 0);
    println!("{x}");

    let x = find_index(sats, 3);
    println!("{x}");
    let x = find_index(sats, 4);
    println!("{x}");
    let x = find_index(sats, 5);
    println!("{x}");

    let x = find_index(sats, 6);
    println!("{x}");
}

/*#[test]
fn xxx111() {
    let sats = &vec![Interval(3,5), Literal(7)];
    let x = find_index(sats, 0);
    let y = find_index_adj(sats, 0);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 3);
    let y = find_index_adj(sats, 3);
    println!("{x} <=> {:?}", y);
    let x = find_index(sats, 4);
    let y = find_index_adj(sats, 4);
    println!("{x} <=> {:?}", y);
    let x = find_index(sats, 5);
    let y = find_index_adj(sats, 5);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 6);
    let y = find_index_adj(sats, 6);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 7);
    let y = find_index_adj(sats, 7);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 8);
    let y = find_index_adj(sats, 8);
    println!("{x} <=> {:?}", y);
}

#[test]
fn xxx222() {
    let sats = &vec![Literal(3), Literal(5), Literal(7)];
    let x = find_index(sats, 0);
    let y = find_index_adj(sats, 0);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 3);
    let y = find_index_adj(sats, 3);
    println!("{x} <=> {:?}", y);
    let x = find_index(sats, 4);
    let y = find_index_adj(sats, 4);
    println!("{x} <=> {:?}", y);
    let x = find_index(sats, 5);
    let y = find_index_adj(sats, 5);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 6);
    let y = find_index_adj(sats, 6);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 7);
    let y = find_index_adj(sats, 7);
    println!("{x} <=> {:?}", y);

    let x = find_index(sats, 8);
    let y = find_index_adj(sats, 8);
    println!("{x} <=> {:?}", y);
}*/

#[test]
fn ggg() {
    let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 8..11];
    let correct_state = vec![Interval(0,2), Interval(4,5), Interval(8,10)];
    let correct_output: Vec<usize> = vec![0,1,2,4,5,8,9,10];

    let mut c = 0usize;
    for perm in items.iter().permutations(items.len()) {
        println!("-----------Iter {c}---------------------");
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: None, max: None};
        let mut result = Vec::new();

        for i in perm {
            let res = x.insert(vec![i.clone()]);
            for re in res {
                for r in re {
                    result.push(r);
                }
            }
        }
        result.sort();
        assert_eq!(x.satisfactions, correct_state);
        assert_eq!(result, correct_output);
        c += 1;
    }
}