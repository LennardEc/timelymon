use crate::operators::data_structures::observation_sequence::{InfinityIntervals, ObservationSequence};
use crate::progress::time_message::TimeMessage;
use std::ops::Range;

/// The time points a date at `tp` updates: `range`, the betas whose window
/// reaches the date, widened to the undated time points next to `tp`. The
/// date bounds their timestamps, from above below `tp` and from below above
/// it, which can put a position into the window of a beta there or place a
/// parked one. Undated time points further away keep their bounds (a nearer
/// date bounds them), and so do those above the last date (no date bounds
/// them from above, so none of their betas is placed by it).
pub fn with_undated_neighbours(range: Range<usize>, tp: usize, obs_seq: &ObservationSequence) -> Range<usize> {
    let below = match tp.checked_sub(1).map(|t| obs_seq.interval_at(t)) {
        Some(InfinityIntervals::Interval(first, last, ..)) if last + 1 == tp => first,
        _ => tp,
    };
    let above = match obs_seq.interval_at(tp + 1) {
        InfinityIntervals::Interval(first, last, ..) if first == tp + 1 => last + 1,
        _ => tp + 1,
    };
    range.start.min(below)..range.end.max(above)
}

/// The selector of one sweep over the time points of the time message `m`:
/// `select(t)` is the selector of a sweep at the time point `t` alone, and the
/// sweep over `m` looks at the hull of its first and its last time point's.
/// Both ends of a time point's selector move up with it, so the hull holds the
/// selector of every time point in between; a selector only chooses which
/// records to look at again, so a wider one is sound. For one time point it is
/// that time point's selector.
pub fn message_selector(
    m: &TimeMessage,
    mut select: impl FnMut(usize) -> Option<Range<usize>>,
) -> Option<Range<usize>> {
    let first = select(m.lo);
    if m.lo == m.hi {
        return first;
    }
    band_hull(first, select(m.hi))
}

/// The hull of two selectors, from the lower start to the higher end; the one
/// there is when the other selects nothing. A selector only chooses which
/// records a sweep looks at again, so the hull serves for both.
pub fn band_hull(a: Option<Range<usize>>, b: Option<Range<usize>>) -> Option<Range<usize>> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.start.min(b.start)..a.end.max(b.end)),
        (one, other) => one.or(other),
    }
}

/// The selector of a PREVIOUS or NEXT sweep over the time message `m`: from
/// the time point before its first one to its last one, each of whose
/// verdicts a timestamp of `m` can decide.
pub fn step_selector(m: &TimeMessage) -> Range<usize> {
    m.lo.saturating_sub(1)..m.hi + 1
}

pub fn build_range(range: Range<usize>, tp: usize) -> Range<usize> {
    if tp < range.end {
        tp..range.end
    } else if tp > range.end {
        range.start..tp
    } else {
        range
    }
}

#[cfg(test)]
mod band_hull_tests {
    use super::band_hull;

    /// The hull runs from the lower start to the higher end, over a gap
    /// between the two too; a selector that selects nothing leaves the other.
    #[test]
    fn the_hull_of_two_selectors() {
        assert_eq!(band_hull(None, None), None);
        assert_eq!(band_hull(Some(2..5), None), Some(2..5));
        assert_eq!(band_hull(None, Some(2..5)), Some(2..5));
        assert_eq!(band_hull(Some(2..5), Some(8..9)), Some(2..9));
        assert_eq!(band_hull(Some(8..9), Some(2..5)), Some(2..9));
        assert_eq!(band_hull(Some(2..7), Some(4..6)), Some(2..7));
        assert_eq!(band_hull(Some(3..3), Some(1..1)), Some(1..3));
    }
}
