use std::collections::BTreeSet;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal, DecimalOrInf};
use crate::parser::formula_syntax_tree::Constant::Int;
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

#[derive(Clone)]
pub struct AggrDefault { default: Constant }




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

pub fn init_aggregation_logic_term(agg: AggFunc, cst: Constant) -> Box<dyn AggregationLogic> {
    match agg {
        AggFunc::Cnt => AggrCnt::init_term(cst),
        AggFunc::Sum => AggrSum::init_term(cst),
        AggFunc::Avg => AggrAvg::init_term(cst),
        AggFunc::Med => AggrMed::init_term(cst),
        AggFunc::Min => AggrMin::init_term(cst),
        AggFunc::Max => AggrMax::init_term(cst),
    }
}

pub fn default_aggregation_logic(cst: Constant) -> Box<dyn AggregationLogic> {
    Box::new(AggrDefault { default: cst })
}


impl AggregationLogic for AggrCnt {
    fn lift(_rec: &Valuation, _term_index: usize) -> Self { AggrCnt { count: 1 } }

    fn lift_term(_cst: Constant) -> Self where Self: Sized { AggrCnt { count: 1 } }

    fn extract(&mut self) -> Constant { Int(self.count as i64) }

    fn add(&mut self, _rec: &Valuation, _term_index: usize) { self.count += 1; }

    fn add_cst(&mut self, _cst: Constant) { self.count += 1; }
}

impl AggregationLogic for AggrSum {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrSum { sum: rec[term_index].clone() }
    }

    fn lift_term(cst: Constant) -> Self where Self: Sized {
        AggrSum { sum: cst }
    }

    fn extract(&mut self) -> Constant { self.sum.clone() }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.sum += rec[term_index].clone();
    }

    fn add_cst(&mut self, cst: Constant) { self.sum += cst }
}


impl AggregationLogic for AggrAvg {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrAvg { sum: rec[term_index].clone(), count: 1 }
    }

    fn lift_term(cst: Constant) -> Self where Self: Sized {
        AggrAvg { sum: cst, count: 1 }
    }

    fn extract(&mut self) -> Constant {
        self.sum.clone() / Int(self.count as i64)
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.sum += rec[term_index].clone();
        self.count += 1;
    }

    fn add_cst(&mut self, cst: Constant) {
        self.sum += cst;
        self.count += 1;
    }
}

impl AggregationLogic for AggrMed {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMed { meds: BTreeSet::from_iter(vec![rec[term_index].clone()]) }
    }

    fn lift_term(cst: Constant) -> Self where Self: Sized { AggrMed { meds: BTreeSet::from([cst]) } }

    fn extract(&mut self) -> Constant {
        let length = self.meds.len();
        if length % 2 == 0 && length >= 2 {
            let mid_l = self.meds.iter().nth(length/2 - 1).unwrap().clone();
            let mid_r = self.meds.iter().nth(length/2).unwrap().clone();
            (mid_l.clone() + mid_r.clone()) / Int(2)
        } else {
            let mid = self.meds.iter().nth(length/2).unwrap().clone();
            mid.clone() + Constant::Flt(DecimalOrInf::Decimal(Decimal::new(0.0)))
        }
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.meds.insert(rec[term_index].clone());
    }

    fn add_cst(&mut self, cst: Constant) { self.meds.insert(cst); }
}


impl AggregationLogic for AggrMin {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMin { min: rec[term_index].clone() }
    }

    fn lift_term(cst: Constant) -> Self where Self: Sized {
        AggrMin { min: cst }
    }

    fn extract(&mut self) -> Constant { self.min.clone() }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        let new = rec[term_index].clone();
        if new < self.min { self.min = new; }
    }

    fn add_cst(&mut self, new: Constant) { if new < self.min { self.min = new; } }
}

impl AggregationLogic for AggrMax {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMax { max: rec[term_index].clone() }
    }

    fn lift_term(cst: Constant) -> Self where Self: Sized {
        AggrMax { max: cst }
    }

    fn extract(&mut self) -> Constant { self.max.clone() }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        let new = rec[term_index].clone();
        if new > self.max { self.max = new; }
    }

    fn add_cst(&mut self, new: Constant) {
        if new > self.max { self.max = new; }
    }
}

impl AggregationLogic for AggrDefault {
    fn lift(_rec: &Valuation, _term_index: usize) -> Self where Self: Sized {
        todo!()
    }

    fn lift_term(cst: Constant) -> Self where Self: Sized {
        AggrDefault { default: cst }
    }

    fn extract(&mut self) -> Constant {
        self.default.clone()
    }

    fn add(&mut self, _rec: &Valuation, _term_index: usize) {
        todo!()
    }

    fn add_cst(&mut self, _cst: Constant) {
        todo!()
    }
}