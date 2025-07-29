use crate::timeunits::TimeInterval;

pub enum OperatorTyp {
    FutureOp(TimeInterval),
    PastOp(TimeInterval),
    BaseOp
}
