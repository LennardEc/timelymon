use crate::building_blocks::shared::{max_opt, min_opt};
use crate::progress::settled::Prefix;

pub struct NotificatorWithMemory {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
}

impl NotificatorWithMemory {
    pub(crate) fn init() -> Self {
        NotificatorWithMemory {
            notified_until: None,
            lowest_time_point: None,
            highest_time_point: None,
        }
    }

    pub(crate) fn register_time_point(self: &mut Self, time_point: usize) {
        self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
        self.highest_time_point = max_opt(self.highest_time_point, time_point);
    }

    /// Every time point of `lo..=hi`.
    pub(crate) fn register_time_points(self: &mut Self, lo: usize, hi: usize) {
        self.register_time_point(lo);
        self.register_time_point(hi);
    }

    /*pub(crate) fn register_time(self: &mut Self, time_point: TDataTime) {
        if let TimePoint(time_point) = time_point {
            self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
            self.highest_time_point = max_opt(self.highest_time_point, time_point);
        }
    }

    pub(crate) fn process_until(self: &mut Self, frontier: Vec<Option<TDataTime>>) -> Range<usize> {
        if frontier.is_empty() { return 0..0; }

        let new_high = if !frontier.iter().all(|x| {x.is_none()}) {
            let mut min_tp : Option<usize> = None;
            for opt_t in frontier {
                if let Some(TimePoint(frontier_tp)) = opt_t {
                    min_tp = min_opt(min_tp, *frontier_tp);
                }
            }
            min_tp.unwrap_or(0)
        } else {
            self.highest_time_point.unwrap_or(0)
        };

        // new high is the minimal shared frontier,
        // but since the frontier is not elapsed only consider strictly smaller
        let clean_up_range = (self.notified_until.unwrap_or(0))..new_high;
        self.notified_until = Some(new_high);
        return clean_up_range;
    }*/

    /// The highest time point whose prefix is settled, when it moved past
    /// the last one reported: below the floor, the time point before it;
    /// drained, the highest registered time point (0 if none). `Blocked` and
    /// `Below(0)` report nothing and change nothing.
    pub(crate) fn highest_tp(&mut self, prefix: Prefix) -> Option<usize> {
        let new_high = prefix.last_settled(Some(self.highest_time_point.unwrap_or(0)))?;
        if let Prefix::Below(floor) = prefix {
            self.lowest_time_point = Some(floor);
        }
        if self.notified_until.is_some_and(|old| new_high <= old) {
            return None;
        }
        self.notified_until = Some(new_high);
        Some(new_high)
    }
}

/// `highest_tp` as it folded the inputs' scalars itself before reading a
/// `Prefix`, frozen: the oracle of the tests.
#[cfg(test)]
pub(crate) mod legacy {
    use super::NotificatorWithMemory;
    use crate::building_blocks::shared::min_opt;
    use crate::types::TDataTime;
    use crate::types::TDataTime::TimePoint;

    pub(crate) fn highest_tp(n: &mut NotificatorWithMemory, frontier: Vec<Option<TDataTime>>) -> Option<usize> {
        if frontier.is_empty() {
            return None;
        }

        let new_high = if !frontier.iter().all(|x| x.is_none()) {
            let mut min_tp: Option<usize> = None;
            for opt_t in frontier {
                if let Some(TimePoint(frontier_tp)) = opt_t {
                    min_tp = min_opt(min_tp, frontier_tp);
                }
            }

            match min_tp {
                // No TimePoint frontier left (inputs at Top): nothing safe to report yet.
                None => return None,
                // Data at exactly the frontier tp can still arrive; tp 0 has no
                // completed predecessor.
                Some(0) => return None,
                Some(new_min) => {
                    n.lowest_time_point = Some(new_min);
                    new_min - 1
                }
            }
        } else {
            n.highest_time_point.unwrap_or(0)
        };

        if let Some(old) = n.notified_until {
            if new_high <= old {
                return None;
            }
        }

        n.notified_until = Some(new_high);
        return Some(new_high);
    }
}

#[cfg(test)]
mod tests {
    use super::{legacy, NotificatorWithMemory};
    use crate::progress::frontier_domain::antichains;
    use crate::progress::settled::{Prefix, SettledView, TopRule};
    use crate::types::{FrontierScalar, TDataTime};
    use timely::progress::frontier::AntichainRef;

    fn marks(n: &NotificatorWithMemory) -> (Option<usize>, Option<usize>, Option<usize>) {
        (n.notified_until, n.lowest_time_point, n.highest_time_point)
    }

    /// Fed `prefix(Block)`, the reader answers as the frozen fold fed the
    /// same inputs' scalars and leaves the same marks, from every state of
    /// marks in {None} and a few time points, over the one-, two- and
    /// three-input domains (a sequence of activations is a sequence of such
    /// calls, each from the state the last one left). An empty scalar list,
    /// the LETPAST gate's "no release", is `Prefix::Blocked`.
    #[test]
    fn a_prefix_reads_like_the_frozen_scalar_fold() {
        let marks_of = [None, Some(0), Some(2), Some(5), Some(9)];
        let mut view = SettledView::new();
        let mut check = |fs: &[AntichainRef<'_, TDataTime>]| {
            view.reread(fs.iter().copied());
            let scalars: Vec<Option<TDataTime>> = fs.iter().map(|f| f.scalar()).collect();
            for &notified_until in &marks_of {
                for &highest_time_point in &marks_of {
                    let state = NotificatorWithMemory { notified_until, lowest_time_point: Some(1), highest_time_point };
                    let (mut old, mut new) = (NotificatorWithMemory { ..state }, NotificatorWithMemory { ..state });
                    let want = legacy::highest_tp(&mut old, scalars.clone());
                    assert_eq!(new.highest_tp(view.prefix(TopRule::Block)), want, "{scalars:?}");
                    assert_eq!(marks(&new), marks(&old), "{scalars:?}");
                    let (mut old, mut new) = (NotificatorWithMemory { ..state }, NotificatorWithMemory { ..state });
                    assert_eq!(new.highest_tp(Prefix::Blocked), legacy::highest_tp(&mut old, Vec::new()));
                    assert_eq!(marks(&new), marks(&old));
                }
            }
        };
        for a in &antichains(8, 3) {
            check(&[a.borrow()]);
        }
        let pairs = antichains(5, 2);
        for a in &pairs {
            for b in &pairs {
                check(&[a.borrow(), b.borrow()]);
            }
        }
        let ones = antichains(4, 1);
        for a in &ones {
            for b in &ones {
                for c in &ones {
                    check(&[a.borrow(), b.borrow(), c.borrow()]);
                }
            }
        }
    }

    /// The LETPAST gate's one-position release: `Below(p + 1)` is the frozen
    /// fold of `[TimePoint(p + 1)]`.
    #[test]
    fn the_one_position_release_is_the_frozen_fold() {
        for p in 0usize..12 {
            for notified_until in [None, Some(p.saturating_sub(1)), Some(p), Some(p + 1)] {
                let state = NotificatorWithMemory { notified_until, lowest_time_point: None, highest_time_point: Some(20) };
                let (mut old, mut new) = (NotificatorWithMemory { ..state }, NotificatorWithMemory { ..state });
                let want = legacy::highest_tp(&mut old, vec![Some(TDataTime::TimePoint(p + 1))]);
                assert_eq!(new.highest_tp(Prefix::Below(p + 1)), want);
                assert_eq!(marks(&new), marks(&old));
            }
        }
    }
}
