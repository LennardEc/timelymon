
struct RunningAverage {
    sum: usize,
    count: usize
}

impl RunningAverage {
    fn init() -> Self { RunningAverage { sum: 0, count: 0, } }
    fn add(&mut self, n: usize) { self.sum += n; self.count += 1; }
    fn sum(&mut self) -> usize { self.sum }
    fn count(&mut self) -> usize { self.count }
    fn minus(&mut self, n: usize) { self.sum -= n; self.count -= 1; }
    fn avg(&mut self) -> f64 { self.sum as f64 / self.count as f64 }
}


pub struct StateAggregator {
    avg_min: RunningAverage,
    avg_max: RunningAverage,
    avg_len: RunningAverage,
    minimal_percentage_of_outdated: f64,
    minimal_number_of_ranges_per_key: usize,
}

impl StateAggregator {
    pub fn init(min_num: usize, out_dated: f64) -> Self {
        StateAggregator {
            avg_min: RunningAverage::init(),
            avg_max: RunningAverage::init(),
            avg_len: RunningAverage::init(),
            minimal_percentage_of_outdated: out_dated,
            minimal_number_of_ranges_per_key: min_num
        }
    }

    pub fn add(&mut self, min: usize, max: usize, len: usize) {
        self.avg_min.add(min);
        self.avg_max.add(max);
        self.avg_range.add(max-min);
        self.avg_len.add(len);
    }

    pub fn subtract(&mut self, min: usize, max: usize, len: usize) {
        self.avg_min.minus(min);
        self.avg_max.minus(max);
        self.avg_len.add(len);
    }

    pub fn verdict(&mut self, cut_off: usize, map_len: usize) -> bool {
        let min_avg = self.avg_min.avg();
        let max_avg = self.avg_max.avg();

        if min_avg >= max_avg { return false }
        let avg_outdated_pct = ((cut_off as f64)-min_avg) / (max_avg-min_avg);

        if map_len == 0 { return false }
        let len_cnt = self.avg_len.count();
        let average_length_per_key = len_cnt / map_len;

        average_length_per_key > self.minimal_number_of_ranges_per_key
            && avg_outdated_pct > self.minimal_percentage_of_outdated
    }

    pub fn reset(&mut self) {
        self.avg_min = RunningAverage::init();
        self.avg_max = RunningAverage::init();
        self.avg_len = RunningAverage::init();
    }
}