use crate::core::stop::stop_run;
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
// realistically overflow (it takes 2^64 terms); mixed Int/Flt input promotes
// the accumulator to f64. SUM's result must still fit i64 (`AggrSum::value`);
// AVG's is a float.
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

impl AggrSum {
    /// The sum, or the error that stops the run when an integer sum lies
    /// outside the i64 range: VeriMon's integers have no bound, so no i64 is
    /// the right verdict there.
    fn value(&self) -> Result<Constant, String> {
        match &self.sum {
            SumAcc::Int(i) => i64::try_from(*i).map(Int).map_err(|_| {
                format!(
                    "SUM overflow: the sum {i} lies outside the 64-bit integer range [{}, {}]",
                    i64::MIN,
                    i64::MAX
                )
            }),
            SumAcc::Flt(f) => Ok(Constant::Flt(DecimalOrInf::Decimal(Decimal::new(*f)))),
        }
    }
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
        self.value().unwrap_or_else(|overflow| stop_run(&overflow))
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

/// A numeric constant as a float, as MED reads its values.
fn float_of(cst: &Constant) -> f64 {
    match cst {
        Int(x) => *x as f64,
        Constant::Flt(DecimalOrInf::Decimal(d)) => d.clone().reverse(),
        _ => panic!("MED undefined on this constant"),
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
            // The mean of the two middle values, each taken as a float before
            // they are added, as VeriMon defines it: two integers near the
            // ends of i64 would overflow if added as integers.
            let mid_l = float_of(&self.nth(length / 2 - 1));
            let mid_r = float_of(&self.nth(length / 2));
            Constant::Flt(DecimalOrInf::Decimal(Decimal::new((mid_l + mid_r) / 2.0)))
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

#[cfg(test)]
mod tests {
    use super::{init_aggregation_logic_term, AggrSum};
    use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
    use crate::parser::formula_syntax_tree::Constant::{Flt, Int};
    use crate::parser::formula_syntax_tree::{AggFunc, Constant, Decimal, DecimalOrInf};

    /// SUM of `values`, in the order given: the sum, or the error that stops
    /// the run.
    fn sum(values: &[i64]) -> Result<Constant, String> {
        let mut sum = AggrSum::lift(Int(values[0]));
        for &x in &values[1..] {
            sum.add_cst(Int(x));
        }
        sum.value()
    }

    /// A SUM whose result leaves the i64 range is an error naming SUM and the
    /// exact sum, never a wrapped number; a running sum that leaves the range
    /// and comes back is a number. AVG divides the sum as a float, so it has
    /// no such error.
    #[test]
    fn a_sum_beyond_the_i64_range_is_an_error_not_a_number() {
        let range = format!("outside the 64-bit integer range [{}, {}]", i64::MIN, i64::MAX);
        assert_eq!(sum(&[i64::MAX, 1]), Err(format!("SUM overflow: the sum 9223372036854775808 lies {range}")));
        assert_eq!(sum(&[i64::MAX, i64::MAX]), Err(format!("SUM overflow: the sum 18446744073709551614 lies {range}")));
        assert_eq!(sum(&[-i64::MAX, -2]), Err(format!("SUM overflow: the sum -9223372036854775809 lies {range}")));
        assert_eq!(sum(&[i64::MAX, 1, -1]), Ok(Int(i64::MAX)));
        assert_eq!(sum(&[i64::MIN, 1, -1]), Ok(Int(i64::MIN)));
        let mut avg = init_aggregation_logic_term(AggFunc::Avg, Int(i64::MAX));
        avg.add_cst(Int(i64::MAX));
        avg.add_cst(Int(i64::MAX));
        assert_eq!(avg.extract(), float(i64::MAX as f64));
    }

    /// MED of `values`, in the order given.
    fn median(values: &[i64]) -> Constant {
        let mut med = init_aggregation_logic_term(AggFunc::Med, Int(values[0]));
        for &x in &values[1..] {
            med.add_cst(Int(x));
        }
        med.extract()
    }

    fn float(x: f64) -> Constant {
        Flt(DecimalOrInf::Decimal(Decimal::new(x)))
    }

    /// The two middle values of an even count near the ends of i64: their
    /// sum leaves i64, which wrapped to a negative median at i64::MAX and to
    /// 0 at i64::MIN. VeriMon takes each as a float before adding them.
    #[test]
    fn median_of_an_even_count_near_the_ends_of_i64() {
        assert_eq!(median(&[i64::MAX, i64::MAX]), float(i64::MAX as f64));
        assert_eq!(median(&[i64::MAX, 0, i64::MAX - 1, i64::MAX]), float(2f64.powi(63)));
        assert_eq!(median(&[i64::MIN, i64::MIN]), float(i64::MIN as f64));
        assert_eq!(median(&[i64::MIN, i64::MAX]), float(0.0));
    }

    /// Above 2^53 a float cannot hold every integer: 2^53 + 1 becomes 2^53,
    /// and 2^53 + 1.0 rounds back to 2^53. VeriMon rounds each middle value
    /// before adding, so the median of {1, 2^53 + 1} is 2^52, not the
    /// 2^52 + 1 that adding the integers first gives.
    #[test]
    fn median_of_an_even_count_rounds_each_middle_value_first() {
        let big = (1i64 << 53) + 1;
        assert_eq!(median(&[1, big]), float((1i64 << 52) as f64));
        assert_eq!(median(&[1, 2, 4, 7]), float(3.0));
        assert_eq!(median(&[5, 1, 3]), float(3.0));
    }
}
