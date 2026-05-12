use crate::timeunits::TimeInterval;

#[derive(Debug, PartialEq, Eq, Clone, Ord, PartialOrd, Hash)]
pub enum OperatorTyp {
    FutureOp(TimeInterval),
    PastOp(TimeInterval),
    BaseOp,
}
