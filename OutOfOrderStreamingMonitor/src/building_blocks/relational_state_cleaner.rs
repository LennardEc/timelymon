use crate::building_blocks::frontiered_notificator_with_state::{max_opt, min_opt};
use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;

pub struct RangeStats {
    n: usize, global_min: f64, global_max: f64,
    sum_min: f64, sum_max: f64,
    sum_min_sq: f64, sum_max_sq: f64,
    removed: usize, modified: usize,
    minimal_percentage_of_outdated: f64,
}

impl RangeStats {
    pub fn init(minimal_percentage_of_outdated: f64) -> Self {
        Self {
            n: 0, global_min: f64::INFINITY, global_max: f64::NEG_INFINITY,
            sum_min: 0.0, sum_max: 0.0,
            sum_min_sq: 0.0, sum_max_sq: 0.0,
            removed: 0, modified: 0,
            minimal_percentage_of_outdated
        }
    }

    pub fn add_range(&mut self, min: f64, max: f64, n: usize) {
        self.n += n;
        self.sum_min += min;
        self.sum_max += max;
        self.sum_min_sq += min * min;
        self.sum_max_sq += max * max;

        // Update global min/max
        self.global_min = self.global_min.min(min);
        self.global_max = self.global_max.max(max);
    }
    pub fn update_range(&mut self, old_min: f64, old_max: f64, new_min: f64, new_max: f64, old_n: usize, new_n: usize) {
        // Update sums
        self.n += new_n - old_n;
        self.sum_min += new_min - old_min;
        self.sum_max += new_max - old_max;
        self.sum_min_sq += new_min.powi(2) - old_min.powi(2);
        self.sum_max_sq += new_max.powi(2) - old_max.powi(2);

        // Check if global min/max changed (lazy rescan if needed)
        self.global_min = self.global_min.min(new_min);
        self.global_max = self.global_max.max(new_max);
    }

    pub fn mean_min(&self) -> f64 { self.sum_min / self.n as f64 }
    pub fn mean_max(&self) -> f64 { self.sum_max / self.n as f64 }

    pub fn global_min(&self) -> f64 { self.global_min }
    pub fn global_max(&self) -> f64 { self.global_max }

    pub fn variance_min(&self) -> f64 {
        let mean = self.mean_min();
        (self.sum_min_sq / self.n as f64) - mean * mean
    }
    pub fn variance_max(&self) -> f64 {
        let mean = self.mean_max();
        (self.sum_max_sq / self.n as f64) - mean * mean
    }

    pub fn stddev_min(&self) -> f64 {
        self.variance_min().sqrt()
    }
    pub fn stddev_max(&self) -> f64 {
        self.variance_max().sqrt()
    }

    pub fn register_remove(self: &mut Self) { self.removed += 1; }
    pub fn register_modified(self: &mut Self) { self.modified += 1; }
}




pub struct RelationalStateCleaner {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregator: RangeStats
}

impl RelationalStateCleaner {
    pub fn init(minimal_percentage_of_outdated: f64) -> Self {
        RelationalStateCleaner {
            notified_until: None, lowest_time_point: None,
            highest_time_point: None, state_aggregator: RangeStats::init(minimal_percentage_of_outdated)
        }
    }

    pub fn verdict(&mut self, highest_elapsed: usize) -> bool {
        let mean_min_val = self.state_aggregator.mean_min();
        if mean_min_val > highest_elapsed as f64 { return false }

        let mean_max_val = self.state_aggregator.mean_max();
        if mean_max_val == mean_min_val { return false }

        //println!("Mean\n  Min {}\n  Max {}\nHighest elapsed {}\nPercentage {}", mean_min_val, mean_max_val, highest_elapsed, self.state_aggregator.minimal_percentage_of_outdated);
        let percentage_above_threshold_tmp = (highest_elapsed as f64 - mean_min_val / mean_max_val - mean_min_val) * 0.01f64;
        //println!("Above {}", percentage_above_threshold_tmp);
        //println!("Global Min/Max {}/{}", self.state_aggregator.global_min, self.state_aggregator.global_max);
        percentage_above_threshold_tmp > self.state_aggregator.minimal_percentage_of_outdated
    }

    pub fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize) {
        self.state_aggregator.add_range(new_min as f64, new_max as f64, n)
    }

    pub fn register_removed(&mut self) {
        self.state_aggregator.register_remove();
    }

    pub fn register_modified(&mut self) {
        self.state_aggregator.register_modified();
    }

    pub fn update_range(&mut self, old_min: usize, old_max: usize, new_min: usize, new_max: usize, old_n: usize, new_n: usize) {
        self.state_aggregator.update_range(old_min as f64, old_max as f64,
                                           new_min as f64, new_max as f64,
                                           old_n, new_n)
    }

    // to remove
    pub fn stats(&mut self) -> (usize, usize) {
        (self.state_aggregator.removed, self.state_aggregator.modified)
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        if let TimePoint(time_point) = time_point {
            self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
            self.highest_time_point = max_opt(self.highest_time_point, time_point);
        }
    }

    pub fn reset(self: &mut Self) {
        self.state_aggregator = RangeStats::init(self.state_aggregator.minimal_percentage_of_outdated);
    }

    pub fn highest_tp_to_clean_up(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        if frontier.is_empty() { return None }
        let new_high = if frontier.iter().all(|x| x.is_some()) {
            let tps = frontier.iter().map(|front| front.unwrap().unwrap()).collect::<Vec<usize>>();
            let new_min = *tps.iter().min().unwrap();
            self.lowest_time_point = Some(new_min);
            new_min
        } else {
            if self.highest_time_point.is_none() { return None }
            self.highest_time_point.unwrap()
        };

        return if _inner(self.notified_until, new_high) { None } else {
            self.notified_until = Some(new_high);
            if self.verdict(new_high) {
                /*println!("  Min {}\n  Max {}\n  MMin {}\n  MMax {}\n  N {}",
                    self.state_aggregator.global_min, self.state_aggregator.global_max,
                    self.state_aggregator.mean_min(), self.state_aggregator.mean_max(),
                    self.state_aggregator.n
                );*/
                self.reset();
                Some(new_high)
            } else { None }
        }
    }
}