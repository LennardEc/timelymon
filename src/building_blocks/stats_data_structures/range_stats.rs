#[derive(Debug)]
pub struct RangeStats {
    n: usize,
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
        self.minimal_percentage_of_outdated += self.update_step;
    }
    pub fn decrement_minimal_percentage(&mut self) {
        if self.minimal_percentage_of_outdated > self.update_step {
            self.minimal_percentage_of_outdated -= self.update_step;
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

    pub fn update_range_general(
        &mut self,
        old_min: f64,
        old_max: f64,
        new_min: f64,
        new_max: f64,
        old_n: usize,
        new_n: usize,
    ) {
        if new_n >= old_n {
            self.n = self.n.saturating_add(new_n - old_n);
        } else {
            self.n = self.n.saturating_sub(old_n - new_n);
        }
        if self.n == 0 {
            self.n = 1;
        }

        self.sum_min += new_min - old_min;
        if self.sum_min == 0.0 {
            self.sum_min = new_min;
        }

        self.sum_max += new_max - old_max;
        if self.sum_max == 0.0 {
            self.sum_max = new_max;
        }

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

    pub fn mean_min(&self) -> f64 {
        self.sum_min / self.n as f64
    }
    pub fn mean_max(&self) -> f64 {
        self.sum_max / self.n as f64
    }

    pub fn global_min(&self) -> f64 {
        self.global_min
    }
    pub fn global_max(&self) -> f64 {
        self.global_max
    }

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
