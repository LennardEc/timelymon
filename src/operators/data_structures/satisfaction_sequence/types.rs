use crate::types::Intervals;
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
pub enum BetaFrontierInfo<'a> {
    AllElapsed,
    NoneElapsed,
    /// The prefix case: every tp <= this one is settled.
    ElapsedUpTo(usize),
    /// An arbitrary settled SET, as sorted disjoint time-point intervals.
    ///
    /// RANGES, not a materialised set: a settled set spans the trace, so
    /// enumerating its time-points would be O(trace) to build and to hold. This
    /// is a borrowed slice of the interval ADT the satisfaction sequences
    /// already store (`Vec<Intervals>`), so the variant stays `Copy` and costs
    /// no allocation per key. `ElapsedUpTo(c)` is the special case
    /// `Elapsed(&[Interval(0, c)])`.
    Elapsed(&'a [Intervals]),
}

#[derive(Debug)]
pub enum InsertPlacing {
    Ignore,
    LowerBorder,
    Inside(usize),
    UpperBorder,
}
