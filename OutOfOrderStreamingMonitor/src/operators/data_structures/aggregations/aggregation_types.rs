use std::collections::BTreeSet;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal};
use crate::types::Valuation;

#[derive(Clone)]
pub struct AggrCnt { count: usize }
#[derive(Clone)]
pub struct AggrSum { sum: Constant }

#[derive(Clone)]
pub struct AggrAvg { count: usize, sum: Constant}
#[derive(Clone)]
pub struct AggrMed { meds: BTreeSet<Constant> }

#[derive(Clone)]
pub struct AggrMin { min: Constant }
#[derive(Clone)]
pub struct AggrMax { max: Constant }




pub fn init_aggregation_logic(agg: AggFunc, rec: &Valuation, term_index: usize) -> Box<dyn AggregationLogic> {
    match agg {
        AggFunc::Cnt => AggrCnt::init(rec, term_index),
        AggFunc::Sum => AggrSum::init(rec, term_index),
        AggFunc::Avg => AggrAvg::init(rec, term_index),
        AggFunc::Med => AggrMed::init(rec, term_index),
        AggFunc::Min => AggrMin::init(rec, term_index),
        AggFunc::Max => AggrMax::init(rec, term_index),
    }
}



impl AggregationLogic for AggrCnt {
    fn lift(_rec: &Valuation, _term_index: usize) -> Self { AggrCnt { count: 1 } }

    fn extract(&mut self) -> Constant { Constant::Int(self.count as i64) }

    fn add(&mut self, _rec: &Valuation, _term_index: usize) { self.count += 1; }

    fn add_cst(&mut self, _cst: Constant) { self.count += 1; }

    fn clone(&mut self) -> Box<dyn AggregationLogic> {
        Box::new(AggrCnt { count: self.count.clone() })
    }
}

impl AggregationLogic for AggrSum {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrSum { sum: rec[term_index].clone() }
    }

    fn extract(&mut self) -> Constant { self.sum.clone() }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.sum += rec[term_index].clone();
    }

    fn add_cst(&mut self, cst: Constant) { self.sum += cst }

    fn clone(&mut self) -> Box<dyn AggregationLogic> {
        Box::new(AggrSum { sum: self.sum.clone() })
    }
}


impl AggregationLogic for AggrAvg {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrAvg { sum: rec[term_index].clone(), count: 1 }
    }

    fn extract(&mut self) -> Constant {
        self.sum.clone() / Constant::Int(self.count as i64)
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.sum += rec[term_index].clone();
        self.count += 1;
    }

    fn add_cst(&mut self, cst: Constant) {
        self.sum += cst;
        self.count += 1;
    }

    fn clone(&mut self) -> Box<dyn AggregationLogic> {
        Box::new(AggrAvg {
            count: self.count.clone(),
            sum: self.sum.clone(),
        })
    }
}

impl AggregationLogic for AggrMed {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMed { meds: BTreeSet::from_iter(vec![rec[term_index].clone()]) }
    }

    fn extract(&mut self) -> Constant {
        let length = self.meds.len();
        if length % 2 == 0 && length >= 2 {
            let mid_l = self.meds.iter().nth(length/2 - 1).unwrap().clone();
            let mid_r = self.meds.iter().nth(length/2).unwrap().clone();
            (mid_l.clone() + mid_r.clone()) / Constant::Int(2)
        } else {
            let mid = self.meds.iter().nth(length/2).unwrap().clone();
            mid.clone() + Constant::Flt(Decimal::new(0.0))
        }
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.meds.insert(rec[term_index].clone());
    }

    fn add_cst(&mut self, cst: Constant) { self.meds.insert(cst); }

    fn clone(&mut self) -> Box<dyn AggregationLogic> {
        Box::new(AggrMed { meds: self.meds.clone(), })
    }
}


impl AggregationLogic for AggrMin {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMin { min: rec[term_index].clone() }
    }

    fn extract(&mut self) -> Constant { self.min.clone() }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        let new = rec[term_index].clone();
        if new < self.min { self.min = new; }
    }

    fn add_cst(&mut self, new: Constant) { if new < self.min { self.min = new; } }

    fn clone(&mut self) -> Box<dyn AggregationLogic> {
        Box::new(AggrMin { min: self.min.clone() })
    }
}

impl AggregationLogic for AggrMax {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMax { max: rec[term_index].clone() }
    }

    fn extract(&mut self) -> Constant { self.max.clone() }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        let new = rec[term_index].clone();
        if new > self.max { self.max = new; }
    }

    fn add_cst(&mut self, new: Constant) {
        if new > self.max { self.max = new; }
    }

    fn clone(&mut self) -> Box<dyn AggregationLogic> {
        Box::new(AggrMax { max: self.max.clone() })
    }
}