use crate::building_blocks::shared::{max_opt, min_opt};
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::progress::settled::Prefix;
use crate::types::TDataTime;

pub struct RelationalStateCleaner {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregator: RangeStats,
    adaptation_threshold: f64,
}

impl RelationalStateCleaner {
    pub fn init(minimal_percentage_of_outdated: f64, update_step: f64) -> Self {
        RelationalStateCleaner {
            notified_until: None,
            lowest_time_point: None,
            highest_time_point: None,
            state_aggregator: RangeStats::init(minimal_percentage_of_outdated, update_step),
            adaptation_threshold: 0.75,
        }
    }

    pub fn set_adaptation_threshold(&mut self, threshold: f64) {
        self.adaptation_threshold = threshold;
    }

    pub fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize) {
        self.state_aggregator
            .add_range(new_min as f64, new_max as f64, n)
    }

    pub fn register_removed(&mut self) {
        self.state_aggregator.register_remove();
    }
    pub fn register_modified(&mut self) {
        self.state_aggregator.register_modified();
    }
    pub fn register_nothing(&mut self) {
        self.state_aggregator.register_nothing();
    }

    pub fn dynamic_adapting(&mut self) {
        let use_ful_work = self.state_aggregator.modified() + self.state_aggregator.removed();
        let use_less_work = self.state_aggregator.nothing();
        let total_num_operations = use_less_work + use_ful_work;
        if total_num_operations == 0 {
            return;
        }

        if use_ful_work == total_num_operations {
            // all useful ==> reduce threshold
            self.state_aggregator.decrement_minimal_percentage();
        } else if use_less_work == total_num_operations {
            // all useless ==> increase threshold
            self.state_aggregator.increment_minimal_percentage();
        } else {
            // mixed decide increase or decrease
            let ratio_use_less = use_less_work as f64 / total_num_operations as f64;
            let ratio_use_ful = use_ful_work as f64 / total_num_operations as f64;

            // dynamically adapt the adaptation threshold itself based on the moving average of ratios
            self.adaptation_threshold = (self.adaptation_threshold * 0.9) + (ratio_use_ful * 0.1);

            // bound the threshold to reasonable limits (e.g., between 0.5 and 0.95)
            self.adaptation_threshold = self.adaptation_threshold.clamp(0.5, 0.95);

            // only update the threshold if
            if ratio_use_less > self.adaptation_threshold {
                self.state_aggregator.increment_minimal_percentage();
            }
            if ratio_use_ful > self.adaptation_threshold {
                self.state_aggregator.decrement_minimal_percentage();
            }
        }
    }

    pub fn update_range(
        &mut self,
        old_min: usize,
        old_max: usize,
        new_min: usize,
        new_max: usize,
        old_n: usize,
        new_n: usize,
    ) {
        self.state_aggregator.update_range(
            old_min as f64,
            old_max as f64,
            new_min as f64,
            new_max as f64,
            old_n,
            new_n,
        )
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        // By bounds, not by variant: a covering stamp `Interval(lo, hi)` bounds
        // its payload, so `lo` feeds the low watermark and `hi` the high one.
        // For today's exact stamps lo == hi and this is the old behaviour; a
        // variant match would silently stop tracking the moment producers emit
        // covers, stalling the GC trigger and staling the EOS cut.
        if let Some((lo, hi)) = time_point.bounds() {
            self.lowest_time_point = min_opt(self.lowest_time_point, lo);
            self.highest_time_point = max_opt(self.highest_time_point, hi);
        }
    }

    /// The highest time point the stores may be cleaned up to, when the
    /// settled prefix moved past the last one tried and the statistics say a
    /// clean-up pays: below the floor, the time point before it; drained,
    /// the highest registered time point (none if none). `Blocked` and
    /// `Below(0)` report nothing and change nothing.
    /// The last settled time point of `prefix` (drained, the highest
    /// registered one), without the adaptive trigger: the cut the merged
    /// join and anti-join visit their due keys up to.
    pub fn frontier_cut(&self, prefix: Prefix) -> Option<usize> {
        prefix.last_settled(self.highest_time_point)
    }

    pub fn highest_tp_to_clean_up(&mut self, prefix: Prefix) -> Option<usize> {
        let new_high = prefix.last_settled(self.highest_time_point)?;
        if let Prefix::Below(floor) = prefix {
            self.lowest_time_point = Some(floor);
        }
        if self.notified_until.is_some_and(|old| new_high <= old) {
            return None;
        }
        self.notified_until = Some(new_high);
        if verdict(self, new_high) {
            reset(self);
            Some(new_high)
        } else {
            None
        }
    }
}

/// Adaptive GC trigger; see verdict_range_stats in temporal_state_cleaner.rs
/// for the derivation. Fires when the fraction of the tracked mean state range
/// lying at-or-below the elapsed frontier exceeds the adaptive threshold.
/// Trigger-only: safety of what actually gets removed comes from the
/// frontier-derived cut-off in highest_tp_to_clean_up.
fn verdict(rts: &mut RelationalStateCleaner, highest_elapsed: usize) -> bool {
    let (Some(mean_min_val), Some(mean_max_val)) = (
        rts.state_aggregator.mean_min(),
        rts.state_aggregator.mean_max(),
    ) else {
        // No ranges tracked yet: nothing to reclaim.
        return false;
    };
    let highest_elapsed = highest_elapsed as f64;
    if mean_min_val > highest_elapsed {
        return false;
    }

    if mean_max_val <= mean_min_val {
        // Point-like mean range already elapsed: fully outdated (liveness).
        return true;
    }

    let outdated_fraction =
        ((highest_elapsed - mean_min_val) / (mean_max_val - mean_min_val)).clamp(0.0, 1.0);
    outdated_fraction > rts.state_aggregator.get_minimal_percentage()
}

fn reset(rts: &mut RelationalStateCleaner) {
    rts.state_aggregator = RangeStats::init(
        rts.state_aggregator.get_minimal_percentage(),
        rts.state_aggregator.get_update_step(),
    );
}

/// `highest_tp_to_clean_up` as it folded the inputs' scalars itself before
/// reading a `Prefix`, frozen: the oracle of the tests.
#[cfg(test)]
pub(crate) mod legacy {
    use super::{reset, verdict, RelationalStateCleaner};
    use crate::types::TDataTime;
    use crate::types::TDataTime::TimePoint;

    pub(crate) fn highest_tp_to_clean_up(
        rsc: &mut RelationalStateCleaner,
        frontier: Vec<Option<TDataTime>>,
    ) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool {
            match nu {
                None => false,
                Some(old) => new <= old,
            }
        }

        if frontier.is_empty() {
            return None;
        }
        let new_high = if frontier.iter().all(|x| x.is_none()) {
            // All inputs closed: everything observed is final.
            if rsc.highest_time_point.is_none() {
                return None;
            }
            rsc.highest_time_point.unwrap()
        } else {
            // Only frontiers still holding a TimePoint bound future data; closed
            // inputs (and inputs at Top) can no longer deliver TimePoint data.
            let new_min = frontier
                .iter()
                .filter_map(|front| match front {
                    Some(TimePoint(tp)) => Some(*tp),
                    _ => None,
                })
                .min();
            let Some(new_min) = new_min else {
                return None;
            };
            if new_min == 0 {
                return None;
            }
            rsc.lowest_time_point = Some(new_min);
            // Data at exactly the frontier tp can still arrive; only tps below it are final.
            new_min - 1
        };

        if _inner(rsc.notified_until, new_high) {
            None
        } else {
            rsc.notified_until = Some(new_high);
            if verdict(rsc, new_high) {
                reset(rsc);
                Some(new_high)
            } else {
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{legacy, RelationalStateCleaner};
    use crate::progress::frontier_domain::antichains;
    use crate::progress::settled::{SettledView, TopRule};
    use crate::types::{FrontierScalar, TDataTime};
    use timely::progress::frontier::AntichainRef;

    fn marks(c: &RelationalStateCleaner) -> (Option<usize>, Option<usize>, Option<usize>, Option<f64>) {
        (c.notified_until, c.lowest_time_point, c.highest_time_point, c.state_aggregator.mean_min())
    }

    /// Fed `prefix(Block)`, the cleaner answers as the frozen fold fed the
    /// same inputs' scalars and leaves the same marks, from every state of
    /// marks in {None} and a few time points, with and without tracked
    /// ranges (so the statistics verdict fires and resets, or not), over the
    /// one-, two- and three-input domains.
    #[test]
    fn a_prefix_reads_like_the_frozen_scalar_fold() {
        let marks_of = [None, Some(0), Some(2), Some(5), Some(9)];
        let mut view = SettledView::new();
        let mut check = |fs: &[AntichainRef<'_, TDataTime>]| {
            view.reread(fs.iter().copied());
            let scalars: Vec<Option<TDataTime>> = fs.iter().map(|f| f.scalar()).collect();
            for &notified_until in &marks_of {
                for &highest_time_point in &marks_of {
                    for ranges in [&[][..], &[(0, 3, 2), (1, 9, 4)][..]] {
                        let state = || {
                            let mut c = RelationalStateCleaner::init(0.5, 0.1);
                            for &(lo, hi, n) in ranges {
                                c.insert_range(lo, hi, n);
                            }
                            c.notified_until = notified_until;
                            c.lowest_time_point = Some(1);
                            c.highest_time_point = highest_time_point;
                            c
                        };
                        let (mut old, mut new) = (state(), state());
                        let want = legacy::highest_tp_to_clean_up(&mut old, scalars.clone());
                        assert_eq!(new.highest_tp_to_clean_up(view.prefix(TopRule::Block)), want, "{scalars:?}");
                        assert_eq!(marks(&new), marks(&old), "{scalars:?}");
                    }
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
}
