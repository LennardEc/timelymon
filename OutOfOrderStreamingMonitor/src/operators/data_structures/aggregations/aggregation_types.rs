use std::collections::BTreeSet;
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal};
use crate::types::Valuation;

pub struct AggrCnt { count: usize }

pub struct AggrSum { sum: Constant }
pub struct AggrAvg { count: usize, sum: Constant}

pub struct AggrMin { mins: BTreeSet<Constant> }
pub struct AggrMax { maxs: BTreeSet<Constant> }
pub struct AggrMinUb { min: Constant }
pub struct AggrMaxUb { max: Constant }

pub struct AggrMed { meds: BTreeSet<Constant> }



pub fn init_aggregation_logic(agg: AggFunc, rec: &Valuation, term_index: usize) -> Box<dyn AggregationLogic> {
    match agg {
        AggFunc::Sum => AggrSum::init(rec, term_index),
        AggFunc::Avg => AggrAvg::init(rec, term_index),
        AggFunc::Cnt => AggrCnt::init(rec, term_index),
        AggFunc::Max => AggrMaxUb::init(rec, term_index),
        AggFunc::Min => AggrMinUb::init(rec, term_index),
        AggFunc::Med => AggrMed::init(rec, term_index)
    }
}



impl AggregationLogic for AggrCnt {
    fn lift(_rec: &Valuation, _term_index: usize) -> Self { AggrCnt { count: 1 } }

    fn lower(&mut self) -> Constant { Constant::Int(self.count as i64) }

    fn combine(&mut self, other: &dyn AggregationLogic) { self.count += other.downcast_ref::<AggrCnt>().unwrap().count; }

    fn add(&mut self, _rec: &Valuation, _term_index: usize) { self.count += 1; }

    fn subtract(&mut self, _rec: &Valuation, _term_index: usize) -> bool { if self.count > 0 { self.count -= 1; false } else { true }}
}

impl AggregationLogic for AggrSum {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrSum { sum:rec[term_index].clone() }
    }

    fn lower(&mut self) -> Constant { self.sum.clone() }

    fn combine(&mut self, other: &dyn AggregationLogic) {
        self.sum += other.downcast_ref::<AggrSum>().unwrap().sum.clone();
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.sum += rec[term_index].clone();
    }

    fn subtract(&mut self, rec: &Valuation, term_index: usize) -> bool {
        self.sum -= rec[term_index].clone();
        false
    }
}

impl AggregationLogic for AggrAvg {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrAvg {
            sum: rec[term_index].clone(),
            count: 1
        }
    }

    fn lower(&mut self) -> Constant {
        self.sum.clone() / Constant::Int(self.count as i64)
    }

    fn combine(&mut self, other: &dyn AggregationLogic) {
        let oth = other.downcast_ref::<AggrAvg>().unwrap();
        self.sum += oth.sum.clone();
        self.count += oth.count;
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.sum += rec[term_index].clone();
        self.count += 1;
    }

    fn subtract(&mut self, rec: &Valuation, term_index: usize) -> bool {
        self.sum -= rec[term_index].clone();
        if self.count > 0 { self.count -= 1; false } else { true }
    }
}


impl AggregationLogic for AggrMin {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMin { mins: BTreeSet::from_iter(vec![rec[term_index].clone()])}
    }

    fn lower(&mut self) -> Constant {
        self.mins.first().unwrap().clone()
    }

    fn combine(&mut self, other: &dyn AggregationLogic) {
        let oth = other.downcast_ref::<AggrMin>().unwrap();
        self.mins.append(&mut oth.mins.clone());
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.mins.insert(rec[term_index].clone());
    }

    fn subtract(&mut self, rec: &Valuation, term_index: usize) -> bool {
        let _ = self.mins.remove(&rec[term_index].clone());
        self.mins.is_empty()
    }
}

impl AggregationLogic for AggrMax {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMax { maxs: BTreeSet::from_iter(vec![rec[term_index].clone()])}
    }

    fn lower(&mut self) -> Constant {
        self.maxs.last().unwrap().clone()
    }

    fn combine(&mut self, other: &dyn AggregationLogic) {
        let oth = other.downcast_ref::<AggrMax>().unwrap();
        self.maxs.append(&mut oth.maxs.clone());
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.maxs.insert(rec[term_index].clone());
    }

    fn subtract(&mut self, rec: &Valuation, term_index: usize) -> bool {
        let _ = self.maxs.remove(&rec[term_index].clone());
        self.maxs.is_empty()
    }
}

impl AggregationLogic for AggrMinUb {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMinUb { min: rec[term_index].clone() }
    }

    fn lower(&mut self) -> Constant {
        self.min.clone()
    }

    fn combine(&mut self, other: &dyn AggregationLogic) {
        let oth = other.downcast_ref::<AggrMinUb>().unwrap().min.clone();
        if oth < self.min { self.min = oth; }
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        let new = rec[term_index].clone();
        if new < self.min { self.min = new; }
    }

    fn subtract(&mut self, _rec: &Valuation, _term_index: usize) -> bool { false }
}

impl AggregationLogic for AggrMaxUb {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMaxUb { max: rec[term_index].clone() }
    }

    fn lower(&mut self) -> Constant {
        self.max.clone()
    }

    fn combine(&mut self, other: &dyn AggregationLogic) {
        let oth = other.downcast_ref::<AggrMaxUb>().unwrap().max.clone();
        if self.max < oth { self.max = oth; }
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        let new = rec[term_index].clone();
        if new > self.max { self.max = new; }
    }

    fn subtract(&mut self, _rec: &Valuation, _term_index: usize) -> bool { false }
}


impl AggregationLogic for AggrMed {
    fn lift(rec: &Valuation, term_index: usize) -> Self {
        AggrMed { meds: BTreeSet::from_iter(vec![rec[term_index].clone()]) }
    }

    fn lower(&mut self) -> Constant {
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

    fn combine(&mut self, other: &dyn AggregationLogic) {
        let oth = other.downcast_ref::<AggrMed>().unwrap();
        self.meds.append(&mut oth.meds.clone());
    }

    fn add(&mut self, rec: &Valuation, term_index: usize) {
        self.meds.insert(rec[term_index].clone());
    }

    fn subtract(&mut self, rec: &Valuation, term_index: usize) -> bool {
        let _ = self.meds.remove(&rec[term_index].clone());
        self.meds.is_empty()
    }
}