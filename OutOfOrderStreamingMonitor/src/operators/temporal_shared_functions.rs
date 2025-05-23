use std::collections::{HashMap};
use std::ops::Range;
use crate::types::{merge_and_sort_ranges, range_to_transmission_range, TransmissionRange, Valuation};
use crate::parser::formula_syntax_tree::Constant;

pub fn ranges_to_result(tuple: Vec<Constant>, vals: Vec<Range<usize>>, results : &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    let ranges = vals.into_iter().filter_map(|val| range_to_transmission_range(val)).collect::<Vec<TransmissionRange>>();
    if ranges.is_empty() {return;}
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    existing_ranges.extend(ranges);
    *existing_ranges = merge_and_sort_ranges(existing_ranges);
}

pub fn transmission_ranges_to_result(tuple: Vec<Constant>, ranges: Vec<TransmissionRange>, results : &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    if ranges.is_empty() {return;}
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    existing_ranges.extend(ranges);
    *existing_ranges = merge_and_sort_ranges(existing_ranges);
}

pub fn ranges_to_join_result(non_key: Vec<Constant>, key: Vec<Constant>, vals: Vec<Range<usize>>, results : &mut HashMap<Valuation,HashMap<Valuation, Vec<TransmissionRange>>>) {
    let ranges = vals.into_iter().filter_map(|val| range_to_transmission_range(val)).collect::<Vec<TransmissionRange>>();
    if ranges.is_empty() {return;}
    let existing_ranges = results.entry(key).or_insert_with(HashMap::new).entry(non_key).or_insert_with(Vec::new);
    existing_ranges.extend(ranges);
    *existing_ranges = merge_and_sort_ranges(existing_ranges);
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