#[derive(Debug)]
pub struct RangeStats {
    /// Total number of elements across all tracked ranges (NOT the range count).
    n: usize,
    /// Number of tracked ranges; the divisor for mean_min/mean_max/variance.
    /// 0 means no data is tracked yet (explicit empty state, replacing the
    /// former `sum_min == 0.0` sentinel).
    num_ranges: usize,
    global_min: f64,
    global_max: f64,
    sum_min: f64,
    sum_max: f64,
    sum_min_sq: f64,
    sum_max_sq: f64,
    removed: usize,
    modified: usize,
    nothing: usize,
    minimal_percentage_of_outdated: f64,
    update_step: f64,
}

impl RangeStats {
    pub fn init(minimal_percentage_of_outdated: f64, update_step: f64) -> Self {
        Self {
            n: 0, // sum of length
            num_ranges: 0,
            global_min: f64::INFINITY,
            global_max: f64::NEG_INFINITY,
            sum_min: 0.0,
            sum_max: 0.0,
            sum_min_sq: 0.0,
            sum_max_sq: 0.0,
            removed: 0,
            modified: 0,
            nothing: 0,
            minimal_percentage_of_outdated,
            update_step,
        }
    }

    pub fn reset(&mut self) {
        self.n = 0;
        self.num_ranges = 0;
        self.global_min = f64::INFINITY;
        self.global_max = f64::NEG_INFINITY;
        self.sum_min = 0.0;
        self.sum_max = 0.0;
        self.sum_min_sq = 0.0;
        self.sum_max_sq = 0.0;
        self.removed = 0;
        self.modified = 0;
        self.nothing = 0;
    }

    pub fn get_update_step(&mut self) -> f64 {
        self.update_step
    }

    pub fn get_minimal_percentage(&mut self) -> f64 {
        self.minimal_percentage_of_outdated
    }
    pub fn increment_minimal_percentage(&mut self) {
        // The corrected trigger fraction is clamped to [0, 1]; cap the adaptive
        // threshold strictly below 1.0 so GC can always fire eventually. An
        // unbounded threshold (harmless with the old unbounded statistic) would
        // now silence clean-up forever => unbounded memory growth, not wrongness.
        self.minimal_percentage_of_outdated =
            (self.minimal_percentage_of_outdated + self.update_step).min(0.95);
    }
    pub fn decrement_minimal_percentage(&mut self) {
        if self.minimal_percentage_of_outdated > self.update_step {
            self.minimal_percentage_of_outdated -= self.update_step;
        }
    }

    /// True iff no range is tracked (fresh or just reset): the next
    /// update_range/insert_range call will SEED via add_range.
    pub fn is_empty(&self) -> bool {
        self.num_ranges == 0
    }

    pub fn add_range(&mut self, min: f64, max: f64, n: usize) {
        self.n += n;
        self.num_ranges += 1;
        self.sum_min += min;
        self.sum_max += max;
        self.sum_min_sq += min * min;
        self.sum_max_sq += max * max;

        // Update global min/max
        self.global_min = self.global_min.min(min);
        self.global_max = self.global_max.max(max);
    }

    pub fn update_range_general(
        &mut self,
        old_min: f64,
        old_max: f64,
        new_min: f64,
        new_max: f64,
        old_n: usize,
        new_n: usize,
    ) {
        if self.num_ranges == 0 {
            // Nothing tracked yet (fresh or just reset): delta accounting over
            // empty sums would record only `new - old`. Seed with the updated
            // range instead. This replaces the old `sum_min == 0.0` re-seed
            // sentinel, which misfired whenever the sums legitimately hit 0.0
            // (e.g. range minima at tp 0) and missed every nonzero-delta case.
            self.add_range(new_min, new_max, new_n);
            return;
        }

        if new_n >= old_n {
            self.n = self.n.saturating_add(new_n - old_n);
        } else {
            self.n = self.n.saturating_sub(old_n - new_n);
        }

        self.sum_min += new_min - old_min;
        self.sum_max += new_max - old_max;

        self.sum_min_sq += new_min.powi(2) - old_min.powi(2);
        self.sum_max_sq += new_max.powi(2) - old_max.powi(2);

        self.global_min = self.global_min.min(new_min);
        self.global_max = self.global_max.max(new_max);
    }

    pub fn update_range(
        &mut self,
        old_min: f64,
        old_max: f64,
        new_min: f64,
        new_max: f64,
        old_n: usize,
        new_n: usize,
    ) {
        if self.num_ranges == 0 {
            // Fresh/reset aggregator: seed with the updated range rather than
            // recording a bare delta against empty sums (update_range never had
            // even the old 0.0-sentinel guard, so post-reset deltas were silently
            // accumulated over nothing).
            self.add_range(new_min, new_max, new_n);
            return;
        }

        if new_n >= old_n {
            self.n = self.n.saturating_add(new_n - old_n);
        } else {
            self.n = self.n.saturating_sub(old_n - new_n);
        }
        self.sum_min += new_min - old_min;
        self.sum_max += new_max - old_max;
        self.sum_min_sq += new_min.powi(2) - old_min.powi(2);
        self.sum_max_sq += new_max.powi(2) - old_max.powi(2);

        self.global_min = self.global_min.min(new_min);
        self.global_max = self.global_max.max(new_max);
    }

    /// Mean of the tracked range minima. `None` while no range is tracked
    /// (explicit empty state instead of the former `sum / 0` NaN and the
    /// 0.0-as-unset sentinel).
    pub fn mean_min(&self) -> Option<f64> {
        if self.num_ranges == 0 {
            None
        } else {
            Some(self.sum_min / self.num_ranges as f64)
        }
    }
    /// Mean of the tracked range maxima; `None` while no range is tracked.
    pub fn mean_max(&self) -> Option<f64> {
        if self.num_ranges == 0 {
            None
        } else {
            Some(self.sum_max / self.num_ranges as f64)
        }
    }

    pub fn global_min(&self) -> f64 {
        self.global_min
    }
    pub fn global_max(&self) -> f64 {
        self.global_max
    }

    pub fn variance_min(&self) -> Option<f64> {
        let mean = self.mean_min()?;
        Some((self.sum_min_sq / self.num_ranges as f64) - mean * mean)
    }
    pub fn variance_max(&self) -> Option<f64> {
        let mean = self.mean_max()?;
        Some((self.sum_max_sq / self.num_ranges as f64) - mean * mean)
    }

    pub fn stddev_min(&self) -> Option<f64> {
        self.variance_min().map(f64::sqrt)
    }
    pub fn stddev_max(&self) -> Option<f64> {
        self.variance_max().map(f64::sqrt)
    }

    pub fn register_remove(self: &mut Self) {
        self.removed += 1;
    }
    pub fn register_modified(self: &mut Self) {
        self.modified += 1;
    }
    pub fn register_nothing(self: &mut Self) {
        self.nothing += 1;
    }

    pub fn removed(self: &mut Self) -> usize {
        self.removed
    }
    pub fn modified(self: &mut Self) -> usize {
        self.modified
    }
    pub fn nothing(self: &mut Self) -> usize {
        self.nothing
    }

    pub fn stats(self: &mut Self) -> (usize, usize, usize) {
        (self.modified, self.removed, self.nothing)
    }
}

#[cfg(test)]
mod tests {
    use super::RangeStats;

    #[test]
    fn mean_divides_by_range_count_not_element_count() {
        let mut s = RangeStats::init(0.1, 0.025);
        s.add_range(0.0, 10.0, 5);
        s.add_range(4.0, 6.0, 5);
        assert_eq!(s.mean_min(), Some(2.0));
        assert_eq!(s.mean_max(), Some(8.0));
    }

    #[test]
    fn empty_stats_have_no_means() {
        let s = RangeStats::init(0.1, 0.025);
        assert_eq!(s.mean_min(), None);
        assert_eq!(s.mean_max(), None);
        assert_eq!(s.variance_min(), None);
        assert_eq!(s.stddev_max(), None);
    }

    #[test]
    fn reset_clears_tracked_ranges() {
        let mut s = RangeStats::init(0.1, 0.025);
        s.add_range(1.0, 2.0, 1);
        s.reset();
        assert_eq!(s.mean_min(), None);
        assert_eq!(s.mean_max(), None);
    }

    #[test]
    fn update_on_empty_seeds_instead_of_recording_delta() {
        let mut s = RangeStats::init(0.1, 0.025);
        s.update_range_general(3.0, 7.0, 3.0, 9.0, 2, 3);
        assert_eq!(s.mean_min(), Some(3.0));
        assert_eq!(s.mean_max(), Some(9.0));

        let mut t = RangeStats::init(0.1, 0.025);
        t.update_range(3.0, 7.0, 3.0, 9.0, 2, 3);
        assert_eq!(t.mean_min(), Some(3.0));
        assert_eq!(t.mean_max(), Some(9.0));
    }

    #[test]
    fn zero_sum_min_is_a_legitimate_value_not_a_sentinel() {
        let mut s = RangeStats::init(0.1, 0.025);
        s.add_range(0.0, 5.0, 1);
        // Extend the max of the same range; min stays 0.0 (sum_min == 0.0).
        s.update_range_general(0.0, 5.0, 0.0, 6.0, 1, 2);
        assert_eq!(s.mean_min(), Some(0.0));
        assert_eq!(s.mean_max(), Some(6.0));
    }

    #[test]
    fn update_range_delta_updates_existing_range() {
        let mut s = RangeStats::init(0.1, 0.025);
        s.add_range(2.0, 8.0, 4);
        s.update_range(2.0, 8.0, 1.0, 9.0, 4, 5);
        assert_eq!(s.mean_min(), Some(1.0));
        assert_eq!(s.mean_max(), Some(9.0));
    }

    #[test]
    fn threshold_increment_is_capped_below_one() {
        let mut s = RangeStats::init(0.94, 0.025);
        s.increment_minimal_percentage();
        s.increment_minimal_percentage();
        assert!(s.get_minimal_percentage() <= 0.95);
    }
}
