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
                let mut group_res = vec![agg_val.extract()];
                group_res.extend(valuation.clone());
                transmission_ranges_to_result(group_res, vec![TransmissionRange::Single(key)], res);
            }
        }

        /* todo is this the default behaviour?
        if res.is_empty() && self.group_by_indices.is_empty() {
            res.push(vec![Constant::Int(0)]);
        }*/
    }
}


pub trait AggregationLogic {
    //: Downcast {
    fn init(rec: &Valuation, term_index: usize) -> Box<dyn AggregationLogic> where Self: Sized + 'static {
        Box::new(Self::lift(rec, term_index))
    }

    fn lift(rec: &Valuation, term_index: usize) -> Self where Self: Sized;

    fn extract(&mut self) -> Constant;

    fn add(&mut self, rec: &Valuation, term_index: usize);

    fn add_cst(&mut self, cst: Constant);

    fn clone(&mut self) -> Box<dyn AggregationLogic>;
}