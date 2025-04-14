use std::cmp::{max};
use std::ops::Range;
use crate::operators::data_structures::satisfaction_sequence::shared_functions::AdjResultInsert::{NormalResult, OverlapResult};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::InsertPlacing::{Ignore, Inside, LowerBorder};
use crate::operators::data_structures::satisfaction_sequence::types::{AdjOrdering, AdjResultInsert, IntervalRelationsship, SatsIntervals};
use crate::operators::data_structures::satisfaction_sequence::types::AdjResultInsert::NoResult;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals::{Interval, Literal};
use crate::types::TransmissionRange;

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

pub fn insert_inner(satisfactions: &mut Vec<SatsIntervals>, min: &mut usize, max: &mut usize, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    if ranges.is_empty() { return vec![] }
    let mut new_elems = Vec::new();
    let range_iter = if satisfactions.is_empty() {
        if let Some(new_min) = ranges.first() { *min = new_min.start(); }
        if let Some(new_max) = ranges.last() { *max = new_max.end() }
        satisfactions.push(ranges[0].clone().transmission_range_to_intervals());
        new_elems.push(ranges[0].clone());
        ranges.iter().skip(1)
    } else {
        if let Some(new_min) = ranges.first() { *min = std::cmp::min(*min, new_min.start()) };
        if let Some(new_max) = ranges.last()  { *max = std::cmp::max(*max, new_max.end()) }
        ranges.iter().skip(0)
    };

    for range in range_iter.into_iter() {
        // find next and check successor
        let new = range.clone().transmission_range_to_intervals();
        match find_insert_index(&satisfactions, new) {
            LowerBorder => {
                satisfactions.insert(0, new);
                new_elems.push(range.clone());
            }
            InsertPlacing::UpperBorder => {
                satisfactions.push(new);
                new_elems.push(range.clone());
            }
            Inside(adj_index) => {
                println!("\nBefore {:?}", satisfactions);
                println!("Relation res {:?}", relation(new,satisfactions[adj_index]));
                let tmp_res = match relation(new,satisfactions[adj_index]) {
                    IntervalRelationsship::FullExtension => {
                        merge_full(new, satisfactions, adj_index)
                    }
                    IntervalRelationsship::LeftExtension => {
                        vec![merge_left(new, satisfactions, adj_index).1]
                    }
                    IntervalRelationsship::RightExtension => {
                        merge_right(new, satisfactions, adj_index)
                    }
                    IntervalRelationsship::Less => {
                        satisfactions.insert(adj_index, new);
                        vec![range.start()..range.end()+1]
                    }
                    // Equal will be ignored since it is already accounted for.
                    // Each element that is greater than the predecessor but not the UpperBound will be
                    // less or extending the successor
                    _ => {vec![]}
                };
                println!("After {:?}", satisfactions);
                let mut res = ranges_to_transmission_range(tmp_res);
                if !res.is_empty() { new_elems.append(&mut res) }
            }
            Ignore => { }
        }
    }
    return new_elems
}



fn relation(new: SatsIntervals, old: SatsIntervals) -> IntervalRelationsship {
    println!("Relation\n   ==> new {:?}    old {:?}", new, old);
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
                    } else if y == a || y+1 == a || (x < a && y >= b) {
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

pub fn ranges_to_transmission_range(vec: Vec<Range<usize>>) -> Vec<TransmissionRange> {
    vec.iter().flat_map(|x| { range_to_transmission_range(x) }).collect()
}

pub fn range_to_transmission_range(x: &Range<usize>) -> Option<TransmissionRange> {
    if x.start >= x.end { None } else if x.start+1 == x.end {
        Some(TransmissionRange::Single(x.start))
    } else {
        Some(TransmissionRange::Multiple((x.start, x.end-1)))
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