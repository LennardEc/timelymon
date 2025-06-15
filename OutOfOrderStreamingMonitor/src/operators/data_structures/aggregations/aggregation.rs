use std::collections::{BTreeMap, HashMap};
use std::collections::Bound::Included;
use crate::types::{flatten_ranges, TransmissionRange, Valuation};
use std::ops::Range;
use crate::operators::aggregation::aggregation::reorder_agg_attributes;
use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic;
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};

pub struct Aggr {
    mapping: BTreeMap<usize, HashMap<Valuation, Box<dyn AggregationLogic>>>,
    aggregator: AggFunc,
    term_index: usize,
    group_by_indices: Vec<usize>
}

impl Aggr {
    pub fn init(agg: AggFunc, term_index: usize, grp_indices: Vec<usize>) -> Aggr {
        Aggr { mapping: BTreeMap::new(), aggregator: agg, term_index, group_by_indices: grp_indices }
    }

    pub fn insert(self: &mut Self, valuation: Valuation, ranges: Vec<Range<usize>>) {
        let val_key = reorder_agg_attributes(&valuation, &self.group_by_indices);
        for tp in flatten_ranges(ranges) {
            if !self.mapping.contains_key(&tp) {
                self.mapping.insert(tp, HashMap::new());
            }

            let sub_mapping = self.mapping.get_mut(&tp).unwrap();
            match sub_mapping.get_mut(&val_key) {
                None => {
                    sub_mapping.insert(
                        val_key.clone(),
                        init_aggregation_logic(self.aggregator.clone(),&valuation, self.term_index)
                    );
                }
                Some(aggr_aux) => { aggr_aux.add(&valuation, self.term_index) }
            }
        }
    }

    pub fn release(self: &mut Self, up_to: usize, res: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
        let keys = self.mapping.range((Included(0usize), Included(up_to))).map(|(k, _)| *k).collect::<Vec<usize>>();
        for key in keys {
            for (valuation, agg_val) in self.mapping.remove(&key).unwrap().iter_mut() {
                let mut group_res = vec![agg_val.lower()];
                group_res.extend(valuation.clone());
                transmission_ranges_to_result(group_res, vec![TransmissionRange::Single(key)], res);
            }
        }
    }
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