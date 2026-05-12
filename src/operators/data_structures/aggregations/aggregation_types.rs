use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal, DecimalOrInf};
use std::any::Any;
use std::collections::BTreeSet;

#[derive(Clone)]
pub struct AggrCnt {
    count: usize,
}
#[derive(Clone)]
pub struct AggrSum {
    sum: Constant,
}

#[derive(Clone)]
pub struct AggrAvg {
    count: usize,
    sum: Constant,
}
#[derive(Clone)]
pub struct AggrMed {
    meds: BTreeSet<Constant>,
}

#[derive(Clone)]
pub struct AggrMin {
    min: Constant,
}
#[derive(Clone)]
pub struct AggrMax {
    max: Constant,
}

#[derive(Clone)]
pub struct AggrDefault {
    default: Constant,
}

pub fn init_aggregation_logic_term(agg: AggFunc, cst: Constant) -> Box<dyn AggregationLogic> {
    match agg {
        AggFunc::Cnt => AggrCnt::init(cst),
        AggFunc::Sum => AggrSum::init(cst),
        AggFunc::Avg => AggrAvg::init(cst),
        AggFunc::Med => AggrMed::init(cst),
        AggFunc::Min => AggrMin::init(cst),
        AggFunc::Max => AggrMax::init(cst),
    }
}

impl AggregationLogic for AggrCnt {
    fn lift(_cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrCnt { count: 1 }
    }

    fn extract(&mut self) -> Constant {
        Int(self.count as i64)
    }

    fn add_cst(&mut self, _cst: Constant) {
        self.count += 1;
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.count == other.count
        } else {
            false
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggregationLogic for AggrSum {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrSum { sum: cst }
    }

    fn extract(&mut self) -> Constant {
        self.sum.clone()
    }

    fn add_cst(&mut self, cst: Constant) {
        self.sum += cst
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.sum == other.sum // Compare fields
        } else {
            false // Different types
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggregationLogic for AggrAvg {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrAvg { sum: cst, count: 1 }
    }

    fn extract(&mut self) -> Constant {
        self.sum.clone() / Int(self.count as i64)
    }

    fn add_cst(&mut self, cst: Constant) {
        self.sum += cst;
        self.count += 1;
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.sum == other.sum && self.count == self.count // Compare fields
        } else {
            false // Different types
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggregationLogic for AggrMed {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrMed {
            meds: BTreeSet::from([cst]),
        }
    }

    fn extract(&mut self) -> Constant {
        let length = self.meds.len();
        if length % 2 == 0 && length >= 2 {
            let mid_l = self.meds.iter().nth(length / 2 - 1).unwrap().clone();
            let mid_r = self.meds.iter().nth(length / 2).unwrap().clone();
            (mid_l + mid_r) / Int(2)
        } else {
            let mid = self.meds.iter().nth(length / 2).unwrap().clone();
            mid + Constant::Flt(DecimalOrInf::Decimal(Decimal::new(0.0)))
        }
    }

    fn add_cst(&mut self, cst: Constant) {
        self.meds.insert(cst);
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        fn static_extract(meds: &AggrMed) -> (Constant, Constant, usize) {
            let length = meds.meds.len();
            if length % 2 == 0 && length >= 2 {
                let mid_l = meds.meds.iter().nth(length / 2 - 1).unwrap().clone();
                let mid_r = meds.meds.iter().nth(length / 2).unwrap().clone();
                (mid_l, mid_r, length)
            } else {
                let mid = meds.meds.iter().nth(length / 2).unwrap().clone();
                (mid, Int(0), length)
            }
        }

        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            static_extract(&self) == static_extract(other)
        } else {
            false
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggregationLogic for AggrMin {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrMin { min: cst }
    }

    fn extract(&mut self) -> Constant {
        self.min.clone()
    }

    fn add_cst(&mut self, new: Constant) {
        if new < self.min {
            self.min = new;
        }
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.min == other.min // Compare fields
        } else {
            false
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggregationLogic for AggrMax {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrMax { max: cst }
    }

    fn extract(&mut self) -> Constant {
        self.max.clone()
    }

    fn add_cst(&mut self, new: Constant) {
        if new > self.max {
            self.max = new;
        }
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.max == other.max // Compare fields
        } else {
            false
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggregationLogic for AggrDefault {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrDefault { default: cst }
    }

    fn extract(&mut self) -> Constant {
        self.default.clone()
    }

    fn add_cst(&mut self, _cst: Constant) {
        todo!()
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.default == other.default // Compare fields
        } else {
            false
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
