use crate::operators::data_structures::satisfaction_sequence::shared_functions::AdjResultInsert::{
    NormalResult, OverlapResult,
};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::InsertPlacing::{
    Ignore, Inside, LowerBorder,
};
use crate::operators::data_structures::satisfaction_sequence::types::AdjResultInsert::NoResult;
use crate::operators::data_structures::satisfaction_sequence::types::{
    AdjOrdering, AdjResultInsert, InsertPlacing, IntervalRelationsship,
};
use crate::types::Intervals::{Interval, Literal};
use crate::types::{transmission_range_to_interval, Intervals, TransmissionRange};
use std::cmp::max;
use std::ops::Range;

pub fn compare_insert_adj(existing_interval: &Intervals, new_interval: Intervals) -> AdjOrdering {
    match existing_interval {
        Literal(ex) => match new_interval {
            Literal(a) => {
                if a + 1 == *ex || *ex + 1 == a {
                    AdjOrdering::Overlapping
                } else if a < *ex {
                    AdjOrdering::Less
                } else if a > *ex {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
            }
            Interval(a, b) => {
                if (*ex >= a && *ex <= b) || b + 1 == *ex || *ex + 1 == a {
                    AdjOrdering::Overlapping
                } else if b < *ex {
                    AdjOrdering::Less
                } else if *ex < a {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
            }
        },
        Interval(low, up) => match new_interval {
            Literal(a) => {
                if a + 1 == *low || *up + 1 == a {
                    AdjOrdering::Overlapping
                } else if a < *low {
                    AdjOrdering::Less
                } else if *up < a {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
            }
            Interval(a, b) => {
                if (*low <= b && a <= *up) || b + 1 == *low || up + 1 == a {
                    AdjOrdering::Overlapping
                } else if b < *low {
                    AdjOrdering::Less
                } else if *up < a {
                    AdjOrdering::Greater
                } else {
                    AdjOrdering::Identical
                }
            }
        },
    }
}

fn find_insert_index_inner(tmp: &Vec<Intervals>, k: Intervals) -> AdjResultInsert {
    let mut start = 0i64;
    let mut end = tmp.len() as i64 - 1;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        match compare_insert_adj(&tmp[mid as usize], k) {
            AdjOrdering::Less => {
                end = mid - 1;
            }
            AdjOrdering::Identical => {
                return NoResult;
            }
            AdjOrdering::Overlapping => {
                return OverlapResult(mid);
            }
            AdjOrdering::Greater => {
                start = mid + 1;
            }
        }
    }
    return NormalResult(end);
}

// option is not expressive enough since overlapping should not be incremented by 0, but remain the same
pub fn find_insert_index(tmp: &Vec<Intervals>, k: Intervals) -> InsertPlacing {
    match find_insert_index_inner(tmp, k) {
        NormalResult(index) => {
            if index == -1 {
                LowerBorder
            } else if (index + 1) as usize >= tmp.len() {
                InsertPlacing::UpperBorder
            } else {
                Inside((index + 1) as usize)
            }
        }
        OverlapResult(ind) => Inside(ind as usize),
        NoResult => Ignore,
    }
}

pub fn insert_inner(
    satisfactions: &mut Vec<Intervals>,
    min: &mut usize,
    max: &mut usize,
    ranges: Vec<TransmissionRange>,
) -> Vec<TransmissionRange> {
    if ranges.is_empty() {
        return vec![];
    }
    let mut new_elems = Vec::new();
    let range_iter = if satisfactions.is_empty() {
        satisfactions.push(transmission_range_to_interval(&ranges[0]));
        new_elems.push(ranges[0].clone());
        ranges.iter().skip(1)
    } else {
        ranges.iter().skip(0)
    };

    for range in range_iter.into_iter() {
        // find next and check successor
        let new = transmission_range_to_interval(range);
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
                let tmp_res = match relation(new, satisfactions[adj_index]) {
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
                        vec![range.start()..range.end() + 1]
                    }
                    // Equal will be ignored since it is already accounted for.
                    // Each element that is greater than the predecessor but not the UpperBound will be
                    // less or extending the successor
                    _ => {
                        vec![]
                    }
                };
                let mut res = ranges_to_transmission_range(tmp_res);
                if !res.is_empty() {
                    new_elems.append(&mut res)
                }
            }
            Ignore => {}
        }
    }
    // Derive min/max from the sorted, merged satisfactions so that unsorted
    // input does not corrupt the bounds used by join's pre-filter.
    if let Some(first) = satisfactions.first() {
        *min = first.minimum_of();
    }
    if let Some(last) = satisfactions.last() {
        *max = last.maximum_of();
    }
    new_elems
}

pub fn relation(new: Intervals, old: Intervals) -> IntervalRelationsship {
    match old {
        Literal(a) => match new {
            Literal(x) => {
                if x + 1 == a {
                    IntervalRelationsship::LeftExtension
                } else if a + 1 == x {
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
                } else if y + 1 == a || y == a || (a > x && a <= y) {
                    IntervalRelationsship::LeftExtension
                } else if a + 1 == x || a == x || (x >= a && a < y) {
                    IntervalRelationsship::RightExtension
                } else if y < a {
                    IntervalRelationsship::Less
                } else if a < x {
                    IntervalRelationsship::Greater
                } else {
                    IntervalRelationsship::Equal
                }
            }
        },
        Interval(a, b) => match new {
            Literal(x) => {
                if x == a || x + 1 == a {
                    IntervalRelationsship::LeftExtension
                } else if b == x || b + 1 == x {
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
                } else if y == a || y + 1 == a || (x < a && y >= a) {
                    IntervalRelationsship::LeftExtension
                } else if x == b || b + 1 == x || (y > b && x < b) {
                    IntervalRelationsship::RightExtension
                } else if x > b {
                    IntervalRelationsship::Greater
                } else if y < a {
                    IntervalRelationsship::Less
                } else {
                    IntervalRelationsship::Equal
                }
            }
        },
    }
}

pub fn ranges_to_transmission_range(vec: Vec<Range<usize>>) -> Vec<TransmissionRange> {
    vec.iter()
        .flat_map(|x| range_to_transmission_range(x))
        .collect()
}

pub fn range_to_transmission_range(x: &Range<usize>) -> Option<TransmissionRange> {
    if x.start >= x.end {
        None
    } else if x.start + 1 == x.end {
        Some(TransmissionRange::Single(x.start))
    } else {
        Some(TransmissionRange::Multiple(x.start, x.end - 1))
    }
}

fn merge_left(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> (usize, Range<usize>) {
    if index > 0 {
        let pred = olds[index - 1];
        if pred.maximum_of() + 1 == new.minimum_of() || pred.maximum_of() >= new.minimum_of() {
            let succ = olds.remove(index);
            // Emit only the genuinely-new timepoints as the delta. When `new`
            // OVERLAPS `pred` (pred.max >= new.min) the prefix [new.min, pred.max]
            // is already covered by `pred` and must not be re-emitted, or the
            // same (tp, tuple) verdict is produced twice. Clamp the lower bound
            // up past pred. (In the pure-adjacency case pred.max+1 == new.min
            // this is a no-op; if pred and succ are already adjacent the range
            // collapses to empty and range_to_transmission_range drops it.)
            let range = new.minimum_of().max(pred.maximum_of() + 1)..succ.minimum_of();
            olds[index - 1] = succ.set_low(pred.minimum_of());
            (index - 1, range)
        } else {
            let old = olds.get(index).unwrap();
            let range = new.minimum_of()..old.minimum_of();
            olds[index] = old.set_low(new.minimum_of());
            (index, range)
        }
    } else {
        let old = olds.get(index).unwrap();
        let range = new.minimum_of()..old.minimum_of();
        olds[index] = old.set_low(new.minimum_of());
        (index, range)
    }
}

pub fn remove_loop(new_highest: usize, olds: &mut Vec<Intervals>, index: usize) -> Vec<Intervals> {
    let mut running_index = index + 1;
    let mut remove_index = Vec::new();
    while running_index < olds.len() {
        if let Some(tmp_intervals) = olds.get(running_index) {
            let bordering = new_highest + 1 == tmp_intervals.minimum_of();
            let left_overlap = new_highest >= tmp_intervals.minimum_of();
            let right_overlap = tmp_intervals.maximum_of() <= new_highest;
            if bordering || left_overlap || right_overlap {
                remove_index.push(running_index)
            } else {
                break;
            }
        } else {
            break;
        }
        running_index += 1;
    }

    let mut off_set = 0usize;
    let mut remove_stack = Vec::with_capacity(remove_index.len());
    for rm_ind in remove_index {
        remove_stack.push(olds.remove(rm_ind - off_set));
        off_set += 1;
    }

    remove_stack
}

fn merge_right(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Vec<Range<usize>> {
    let mut result_ranges = Vec::new();
    let new_highest = new.maximum_of();
    let mut old_highest = olds[index].maximum_of();

    let remove_stack = remove_loop(new_highest, olds, index);
    if !remove_stack.is_empty() {
        for remove in remove_stack {
            match remove {
                Literal(a) => {
                    result_ranges.push(old_highest + 1..a);
                    old_highest = a;
                }
                Interval(a, b) => {
                    result_ranges.push(old_highest + 1..a);
                    old_highest = b;
                }
            }
        }
    }

    result_ranges.push(old_highest + 1..new_highest + 1);

    if let Some(tmp) = olds.get(index) {
        olds[index] = tmp.set_up(max(old_highest, new_highest))
    }

    result_ranges
}

fn merge_full(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Vec<Range<usize>> {
    let mut result_ranges = Vec::new();
    let (index, res) = merge_left(new, olds, index);
    result_ranges.push(res);

    let mut res = merge_right(new, olds, index);
    result_ranges.append(&mut res);

    result_ranges
}
