use crate::parser::formula_syntax_tree::Constant;
use crate::types::{range_to_transmission_range, TransmissionRange, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;

pub fn ranges_to_result(
    tuple: Vec<Constant>,
    vals: Vec<Range<usize>>,
    results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
) {
    let ranges = vals
        .into_iter()
        .filter_map(|val| range_to_transmission_range(val))
        .collect::<Vec<TransmissionRange>>();
    if ranges.is_empty() {
        return;
    }
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    merge_new_ranges(existing_ranges, ranges);
}

pub fn transmission_ranges_to_result(
    tuple: Vec<Constant>,
    ranges: Vec<TransmissionRange>,
    results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
) {
    if ranges.is_empty() {
        return;
    }
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    merge_new_ranges(existing_ranges, ranges);
}

// Merges a small batch of new ranges into an already sorted, overlap-free vector,
// keeping that invariant. Linear in existing + new, unlike re-running
// merge_and_sort_ranges over the whole accumulated vector per insertion.
fn merge_new_ranges(existing: &mut Vec<TransmissionRange>, mut new_ranges: Vec<TransmissionRange>) {
    fn push_merged(out: &mut Vec<TransmissionRange>, range: TransmissionRange) {
        if let Some(last) = out.last_mut() {
            if range.start() <= last.end() + 1 {
                let new_end = last.end().max(range.end());
                last.set_range(last.start(), new_end);
                return;
            }
        }
        out.push(range);
    }

    new_ranges.sort_unstable_by_key(|r| r.start());
    let old = std::mem::take(existing);
    existing.reserve(old.len() + new_ranges.len());

    let mut it_old = old.into_iter().peekable();
    let mut it_new = new_ranges.into_iter().peekable();
    loop {
        let take_old = match (it_old.peek(), it_new.peek()) {
            (Some(a), Some(b)) => a.start() <= b.start(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        let range = if take_old {
            it_old.next().unwrap()
        } else {
            it_new.next().unwrap()
        };
        push_merged(existing, range);
    }
}

pub fn build_range(range: Range<usize>, tp: usize) -> Range<usize> {
    if tp < range.end {
        tp..range.end
    } else if tp > range.end {
        range.start..tp
    } else {
        range
    }
}
