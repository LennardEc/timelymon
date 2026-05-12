#[derive(Debug)]
pub enum IntervalRelationsship {
    FullExtension,
    LeftExtension,
    RightExtension,
    Less,
    Equal,
    Greater,
}

#[derive(Debug)]
pub enum AdjOrdering {
    Less,
    Identical,
    Overlapping,
    Greater,
}

pub enum AdjResultInsert {
    NoResult,
    OverlapResult(i64),
    NormalResult(i64),
}

#[derive(Clone, Copy, Debug)]
pub enum BetaFrontierInfo {
    AllElapsed,
    NoneElapsed,
    ElapsedUpTo(usize),
}

#[derive(Debug)]
pub enum InsertPlacing {
    Ignore,
    LowerBorder,
    Inside(usize),
    UpperBorder,
}
