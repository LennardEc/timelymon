use std::collections::{HashMap};
use std::ops::Range;
use crate::types::{merge_and_sort_ranges, range_to_transmission_range, TransmissionRange, Valuation};
use crate::parser::formula_syntax_tree::Constant;

pub fn stream_out_range(vals : Vec<Range<usize>>, tuple: Vec<Constant>, results : &mut HashMap<usize, Vec<Valuation>>) {
    for tp_tmp in vals {
        for tp in tp_tmp {
            results.entry(tp).or_insert(Vec::new()).push(tuple.clone());
        }
    }
}

pub fn ranges_to_result(tuple: Vec<Constant>, vals : Vec<Range<usize>>, results : &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    let ranges = vals.into_iter().filter_map(|val| range_to_transmission_range(val) ).collect::<Vec<TransmissionRange>>();
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    existing_ranges.extend(ranges);
    *existing_ranges = merge_and_sort_ranges(existing_ranges.clone());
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