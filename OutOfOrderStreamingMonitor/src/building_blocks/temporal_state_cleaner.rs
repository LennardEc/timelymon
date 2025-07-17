use crate::building_blocks::shared::{max_opt, min_opt};
use crate::building_blocks::range_stats::RangeStats;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;

use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;

pub struct TemporalStateCleaner {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregator: RangeStats
}

impl TemporalStateCleaner {
    pub fn init(minimal_percentage_of_outdated: f64) -> Self {
        Self {
            notified_until: None, lowest_time_point: None,
            highest_time_point: None, state_aggregator: RangeStats::init(minimal_percentage_of_outdated)
        }
    }

    pub fn modified_removed(&mut self) -> (usize, usize, usize) { self.state_aggregator.stats() }
    pub fn register_remove(&mut self) { self.state_aggregator.register_remove() }
    pub fn register_modified(&mut self) { self.state_aggregator.register_modified() }
    pub fn register_nothing(&mut self) { self.state_aggregator.register_nothing() }

    pub fn verdict(&mut self, highest_elapsed: usize) -> bool {
        let mean_min_val = self.state_aggregator.mean_min();
        if mean_min_val > highest_elapsed as f64 { return false }

        let mean_max_val = self.state_aggregator.mean_max();
        if mean_max_val == mean_min_val { return false }

        let percentage_above_threshold_tmp = (highest_elapsed as f64 - mean_min_val / mean_max_val - mean_min_val) * 0.01f64;
        percentage_above_threshold_tmp > self.state_aggregator.get_minimal_percentage()
    }

    pub fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize) {
        self.state_aggregator.add_range(new_min as f64, new_max as f64, n)
    }

    pub fn update_range(&mut self, old_min: usize, old_max: usize, new_min: usize, new_max: usize, old_n: usize, new_n: usize) {
        self.state_aggregator.update_range(old_min as f64, old_max as f64, new_min as f64, new_max as f64, old_n, new_n)
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        if let TimePoint(time_point) = time_point {
            self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
            self.highest_time_point = max_opt(self.highest_time_point, time_point);
        }
    }

    pub fn reset(self: &mut Self) {
        self.state_aggregator = RangeStats::init(self.state_aggregator.get_minimal_percentage());
    }

    pub fn highest_tp_to_clean_up_future(self: &mut Self, frontier: Vec<Option<&TDataTime>>, upper_bound: usize, obs_seq: &mut ObservationSequence) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        if frontier.is_empty() { return None }
        let new_high = if frontier.iter().all(|x| x.is_some()) {
            let tps = frontier.iter().map(|front| front.unwrap().unwrap()).collect::<Vec<usize>>();
            let new_min = *tps.iter().min().unwrap();
            self.lowest_time_point = min_opt(self.lowest_time_point,new_min);
            new_min
        } else {
            if self.highest_time_point.is_none() { return None }
            self.highest_time_point.unwrap()
        };

        return if _inner(self.notified_until, new_high) { None } else {
            if let Some(safe_tp) = safe_cut_off(new_high, upper_bound, obs_seq) {
                self.notified_until = Some(safe_tp);
                if !self.verdict(safe_tp) { None } else {
                    self.reset();
                    Some(safe_tp)
                }
            } else { None }
        }
    }

    pub fn highest_tp_to_clean_up_past(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        if frontier.is_empty() { return None }
        let new_high = if frontier.iter().all(|x| x.is_some()) {
            let tps = frontier.iter().map(|front| front.unwrap().unwrap()).collect::<Vec<usize>>();
            let new_min = *tps.iter().min().unwrap();
            self.lowest_time_point = min_opt(self.lowest_time_point,new_min);
            new_min
        } else {
            if self.highest_time_point.is_none() { return None }
            self.highest_time_point.unwrap()
        };

        return if _inner(self.notified_until, new_high) { None } else {
            self.notified_until = Some(new_high);
            if !self.verdict(new_high) { None } else {
                self.reset();
                Some(new_high)
            }
        }
    }
}