use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal, DecimalOrInf};
use std::any::Any;
use std::collections::BTreeMap;

#[derive(Clone)]
pub struct AggrCnt {
    count: usize,
}
// SUM/AVG accumulate integers in i128 so that summing i64 inputs cannot
// realistically overflow; mixed Int/Flt input promotes the accumulator to f64.
#[derive(Clone, PartialEq)]
enum SumAcc {
    Int(i128),
    Flt(f64),
}

impl SumAcc {
    fn from_cst(cst: &Constant) -> SumAcc {
        match cst {
            Int(x) => SumAcc::Int(*x as i128),
            Constant::Flt(DecimalOrInf::Decimal(d)) => SumAcc::Flt(d.clone().reverse()),
            _ => panic!("SUM/AVG undefined on this constant"),
        }
    }

    fn add(&mut self, cst: &Constant) {
        let promoted = match (&mut *self, cst) {
            (SumAcc::Int(acc), Int(x)) => {
                *acc += *x as i128;
                None
            }
            (SumAcc::Flt(acc), Int(x)) => {
                *acc += *x as f64;
                None
            }
            (SumAcc::Flt(acc), Constant::Flt(DecimalOrInf::Decimal(d))) => {
                *acc += d.clone().reverse();
                None
            }
            (SumAcc::Int(acc), Constant::Flt(DecimalOrInf::Decimal(d))) => {
                Some(*acc as f64 + d.clone().reverse())
            }
            _ => panic!("SUM/AVG undefined on this constant"),
        };
        if let Some(f) = promoted {
            *self = SumAcc::Flt(f);
        }
    }
}

#[derive(Clone)]
pub struct AggrSum {
    sum: SumAcc,
}

#[derive(Clone)]
pub struct AggrAvg {
    count: usize,
    sum: SumAcc,
}
// MED aggregates a multiset: the map value is the multiplicity of each constant.
#[derive(Clone)]
pub struct AggrMed {
    meds: BTreeMap<Constant, usize>,
    count: usize,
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
        AggrSum {
            sum: SumAcc::from_cst(&cst),
        }
    }

    fn extract(&mut self) -> Constant {
        match &self.sum {
            SumAcc::Int(i) => Int(i64::try_from(*i).expect("SUM exceeds the i64 range")),
            SumAcc::Flt(f) => Constant::Flt(DecimalOrInf::Decimal(Decimal::new(*f))),
        }
    }

    fn add_cst(&mut self, cst: Constant) {
        self.sum.add(&cst)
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
        AggrAvg {
            sum: SumAcc::from_cst(&cst),
            count: 1,
        }
    }

    fn extract(&mut self) -> Constant {
        let sum = match &self.sum {
            SumAcc::Int(i) => *i as f64,
            SumAcc::Flt(f) => *f,
        };
        Constant::Flt(DecimalOrInf::Decimal(Decimal::new(sum / self.count as f64)))
    }

    fn add_cst(&mut self, cst: Constant) {
        self.sum.add(&cst);
        self.count += 1;
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.sum == other.sum && self.count == other.count
        } else {
            false // Different types
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AggrMed {
    /// n-th smallest value of the multiset (0-indexed, respecting multiplicities).
    fn nth(&self, n: usize) -> Constant {
        let mut seen = 0usize;
        for (cst, mult) in self.meds.iter() {
            seen += *mult;
            if n < seen {
                return cst.clone();
            }
        }
        unreachable!("median index beyond multiset size")
    }
}

impl AggregationLogic for AggrMed {
    fn lift(cst: Constant) -> Self
    where
        Self: Sized,
    {
        AggrMed {
            meds: BTreeMap::from([(cst, 1)]),
            count: 1,
        }
    }

    fn extract(&mut self) -> Constant {
        let length = self.count;
        if length % 2 == 0 && length >= 2 {
            let mid_l = self.nth(length / 2 - 1);
            let mid_r = self.nth(length / 2);
            (mid_l + mid_r) / Int(2)
        } else {
            // Coerce the median to a float so MED's output type is uniform;
            // `Int + Flt` is not a supported Constant operation.
            match self.nth(length / 2) {
                Int(x) => Constant::Flt(DecimalOrInf::Decimal(Decimal::new(x as f64))),
                other => other,
            }
        }
    }

    fn add_cst(&mut self, cst: Constant) {
        *self.meds.entry(cst).or_insert(0) += 1;
        self.count += 1;
    }

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.meds == other.meds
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
