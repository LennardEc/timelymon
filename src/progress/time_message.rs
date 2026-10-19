//! One message of the time input, as every operator that reads the time
//! stream reads it.
//!
//! Without `--tp-eq-ts` a message gives one time point its timestamp: it is
//! stamped at that time point and carries the timestamp. Under the flag a
//! message says which time points joined the trace together: it is stamped
//! with the range they cover and carries the first one's number, its
//! timestamp; the others follow by the identity, each one's timestamp is its
//! number. Both are read as one [`TimeMessage`] `lo..=hi` with the first
//! timestamp `ts`, the first kind with `lo == hi`.

use std::ops::RangeInclusive;

use crate::timeunits::TimeInterval;
use crate::types::TDataTime;

/// The time points `lo..=hi` have their timestamps, the first one `ts` and
/// each later one a unit more (see the module doc).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeMessage {
    pub lo: usize,
    pub hi: usize,
    pub ts: usize,
}

impl TimeMessage {
    /// The message stamped `stamp` with payload `payload`; `None` for `Top`.
    /// Drains the payload. A range stamp carries the first time point's
    /// number, a single time point any timestamp.
    pub fn read(stamp: &TDataTime, payload: impl IntoIterator<Item = usize>) -> Option<Self> {
        let (lo, hi) = stamp.bounds()?;
        let mut payload = payload.into_iter();
        let ts = payload.next().expect("a time message carries a timestamp");
        payload.for_each(drop);
        debug_assert!(lo == hi || ts == lo, "time message {lo}..={hi} carries timestamp {ts}, not {lo}");
        Some(TimeMessage { lo, hi, ts })
    }

    /// One time point and its timestamp.
    pub fn point(tp: usize, ts: usize) -> Self {
        TimeMessage { lo: tp, hi: tp, ts }
    }

    /// The time points `lo..=hi`, each with its number as its timestamp.
    pub fn identity(lo: usize, hi: usize) -> Self {
        debug_assert!(lo <= hi, "time message {lo}..={hi}");
        TimeMessage { lo, hi, ts: lo }
    }

    /// The stamp the source gives it.
    pub fn stamp(&self) -> TDataTime {
        TDataTime::covering(self.lo, self.hi)
    }

    pub fn time_points(&self) -> RangeInclusive<usize> {
        self.lo..=self.hi
    }

    /// The timestamp of the last time point, `hi`.
    pub fn ts_hi(&self) -> usize {
        self.ts + (self.hi - self.lo)
    }

    /// The past window of the message: a record at a time point whose
    /// timestamp lies in `[upper, lower]` reaches one of its time points under
    /// `interval`, as `(lower, upper)`: `ts(hi) - a`, `None` when `a` exceeds
    /// it, and `ts(lo) - b`, `None` when the interval is unbounded or `b`
    /// exceeds it. For one time point these are the bounds of its own window.
    pub fn past_bounds(&self, interval: &TimeInterval) -> (Option<usize>, Option<usize>) {
        let lower = self.ts_hi().checked_sub(interval.get_start());
        let upper = if interval.is_infinite() { None } else { self.ts.checked_sub(interval.get_raw_end()) };
        (lower, upper)
    }

    /// The future window of the message: the timestamps `[ts(lo) + a,
    /// ts(hi) + b]` its time points reach under a bounded `interval`.
    pub fn future_bounds(&self, interval: &TimeInterval) -> (usize, usize) {
        (self.ts + interval.get_start(), self.ts_hi() + interval.get_raw_end())
    }
}

#[cfg(test)]
mod tests {
    use super::TimeMessage;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TDataTime;

    #[test]
    fn a_message_reads_its_stamp_and_first_timestamp() {
        let point = TimeMessage::read(&TDataTime::TimePoint(4), [40]).unwrap();
        assert_eq!(point, TimeMessage::point(4, 40));
        assert_eq!((point.time_points(), point.ts_hi()), (4..=4, 40));
        let range = TimeMessage::read(&TDataTime::Interval(5, 9), [5]).unwrap();
        assert_eq!(range, TimeMessage::identity(5, 9));
        assert_eq!((range.time_points(), range.ts_hi(), range.stamp()), (5..=9, 9, TDataTime::Interval(5, 9)));
        assert_eq!(TimeMessage::identity(3, 3).stamp(), TDataTime::TimePoint(3));
        assert_eq!(TimeMessage::read(&TDataTime::Top, [1]), None);
        // a repeated payload is drained
        assert_eq!(TimeMessage::read(&TDataTime::TimePoint(2), vec![20, 20]), Some(TimeMessage::point(2, 20)));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "carries timestamp 6, not 5")]
    fn a_range_carries_its_first_time_point() {
        let _ = TimeMessage::read(&TDataTime::Interval(5, 9), [6]);
    }

    /// The window bounds of a range are the union of its time points' own:
    /// the latest reach of the last one and the earliest of the first one.
    #[test]
    fn window_bounds_cover_every_time_point_of_the_message() {
        let bounded = TimeInterval::new(2, TS::FINITE(5));
        let unbounded = TimeInterval::new(2, TS::INFINITY);
        for (lo, hi) in [(0, 0), (1, 1), (3, 3), (7, 7), (0, 9), (4, 30)] {
            let m = TimeMessage::identity(lo, hi);
            for interval in [bounded, unbounded] {
                let (lower, upper) = m.past_bounds(&interval);
                for t in lo..=hi {
                    let own = TimeMessage::point(t, t).past_bounds(&interval);
                    assert!(own.0.is_none() || own.0 <= lower, "{m:?} {t}");
                    assert!(upper.is_none() || own.1.is_some_and(|u| u >= upper.unwrap()), "{m:?} {t}");
                }
                assert_eq!(lower, hi.checked_sub(2));
            }
            assert_eq!(m.past_bounds(&bounded).1, lo.checked_sub(5));
            assert_eq!(m.past_bounds(&unbounded).1, None);
            assert_eq!(m.future_bounds(&bounded), (lo + 2, hi + 5));
        }
        // one time point: today's bounds of its own timestamp
        let m = TimeMessage::point(3, 40);
        assert_eq!(m.past_bounds(&bounded), (Some(38), Some(35)));
        assert_eq!(m.future_bounds(&bounded), (42, 45));
    }
}
