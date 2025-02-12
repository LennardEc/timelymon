use std::cmp::Ordering;
use std::cmp::Ordering::{Equal, Greater, Less};
use std::ops::Range;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::Intervals::{Interval, Literal};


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

pub fn find_index_neg(tmp : &Vec<Intervals>, k: usize) -> Option<usize> {
    if tmp.len() == 0 { return None }
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 { return None; }

        let comp = compare(&tmp[mid as usize], k);

        if comp == Equal {
            return Some(mid as usize);
        } else if comp == Greater {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum Intervals {
    Literal(usize),
    Interval(usize, usize),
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
        // no duplicates hence unstable is applicable
        let mut internal_ranges = ranges;
        //internal_ranges.sort_unstable();

        // todo condense

        if self.satisfactions.is_empty() {
            if let Some(new_min) = internal_ranges.first() {
                self.min = Some(new_min.start);
            }

            if let Some(new_max) = internal_ranges.last() {
                self.max = Some(new_max.end-1)
            }

            for interval in &internal_ranges {
                let elem = if interval.start == interval.end { Literal(interval.start) } else { Interval(interval.start, interval.end)};
                self.satisfactions.push(elem);
            }
            return internal_ranges
        }


        let mut new_elems = Vec::new();
        for range in internal_ranges {
            // find next and check successor
            if let Some(index) = find_index_neg(&self.satisfactions, range.start) {

            }
        }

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