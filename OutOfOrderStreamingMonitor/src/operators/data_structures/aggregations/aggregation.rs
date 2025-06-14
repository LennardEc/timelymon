use std::collections::HashMap;
use crate::types::{TransmissionRange, Valuation};
use std::ops::Range;
use crate::parser::formula_syntax_tree::Constant;

pub struct Aggr {
    // store a satisfaction sequence with all valid points
    // and a set of betas
    //     get all beta alpha sequences
    //     map the aggregator
    //     combine overlapping
    //ds: HashMap<Valuation, HashMap<Valuation, (Vec<TransmissionRange>, Box<dyn AggregationLogic>)>>,
    term_index: usize,
    group_by_indices : Vec <usize>,
}


pub trait AggregationLogic: Downcast {
    fn init(rec: &Valuation, term_index: usize) -> Box<dyn AggregationLogic> where Self: Sized + 'static {
        Box::new(Self::lift(rec, term_index))
    }

    fn lift(rec: &Valuation, term_index: usize) -> Self where Self: Sized;

    fn lower(&mut self) -> Constant;

    fn combine(&mut self, other: &dyn AggregationLogic);

    fn add(&mut self, rec: &Valuation, term_index: usize);

    fn subtract(&mut self, rec: &Valuation, term_index: usize) -> bool;
}


trait Downcast {
    fn as_any(&self) -> &dyn std::any::Any;
}

impl<T: 'static + AggregationLogic> Downcast for T {
    fn as_any(&self) -> &dyn std::any::Any { self }
}

impl dyn AggregationLogic + '_ {
    pub(crate) fn downcast_ref<T: 'static>(&self) -> Option<&T> { self.as_any().downcast_ref::<T>() }
}


pub fn compute_overlaps(intervals: &[Range<usize>]) -> Vec<(Range<usize>, usize)> {
    if intervals.is_empty() { return vec![]; }

    // Create events: (position, delta) where delta is +1 (start) or -1 (end)
    let mut events: Vec<(usize, i32)> = intervals.iter()
        .flat_map(|range| vec![(range.start, 1), (range.end, -1)])
        .collect();

    // Sort events by position. For equal positions, end events come first (delta = -1 < +1)
    events.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

    let mut result = Vec::new();
    let mut current_count = 0;
    let mut prev_pos = None;

    for (pos, delta) in events {
        if let Some(prev) = prev_pos {
            if pos > prev && current_count > 0 {
                result.push((prev..pos - 1, current_count as usize));
            }
        }
        current_count += delta;
        prev_pos = Some(pos);
    }

    result
}