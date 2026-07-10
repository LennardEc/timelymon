use crate::building_blocks::shared::{max_opt, min_opt};

use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;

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

    /*pub(crate) fn register_time(self: &mut Self, time_point: TDataTime) {
        if let TimePoint(time_point) = time_point {
            self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
            self.highest_time_point = max_opt(self.highest_time_point, time_point);
        }
    }

    pub(crate) fn process_until(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Range<usize> {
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

    pub(crate) fn highest_tp(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Option<usize> {
        if frontier.is_empty() {
            return None;
        }

        let new_high = if !frontier.iter().all(|x| x.is_none()) {
            let mut min_tp: Option<usize> = None;
            for opt_t in frontier {
                if let Some(TimePoint(frontier_tp)) = opt_t {
                    min_tp = min_opt(min_tp, *frontier_tp);
                }
            }

            match min_tp {
                // No TimePoint frontier left (inputs at Top): nothing safe to report yet.
                None => return None,
                // Data at exactly the frontier tp can still arrive; tp 0 has no
                // completed predecessor.
                Some(0) => return None,
                Some(new_min) => {
                    self.lowest_time_point = Some(new_min);
                    new_min - 1
                }
            }
        } else {
            self.highest_time_point.unwrap_or(0)
        };

        if let Some(old) = self.notified_until {
            if new_high <= old {
                return None;
            }
        }

        self.notified_until = Some(new_high);
        return Some(new_high);
    }
}
