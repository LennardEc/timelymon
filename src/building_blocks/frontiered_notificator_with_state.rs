use std::cmp::{max, min};
use std::ops::Range;
use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;
pub struct NotificatorWithStateData {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>
}

pub trait NotificatorWithState {
    fn init() -> Self;
    fn register_time_point(self: &mut Self, time_point: usize);
    fn process_until(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Range<usize>;
}

impl NotificatorWithState for NotificatorWithStateData {
    fn init() -> Self {
        NotificatorWithStateData {
            notified_until: None,
            lowest_time_point: None,
            highest_time_point: None,
        }
    }

    fn register_time_point(self: &mut Self, time_point: usize) {
        self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
        self.highest_time_point = max_opt(self.highest_time_point, time_point);
    }

    fn process_until(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Range<usize> {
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
        // todo how often is the or branch of unwrap triggered??? Would explain unusual number of executions
        self.notified_until = Some(new_high);
        return clean_up_range;
    }
}

fn min_opt(option: Option<usize>, val: usize) -> Option<usize> {
    if let Some(curr) = option {
        Some(min(curr, val))
    } else { Some(val) }
}

fn max_opt(option: Option<usize>, val: usize) -> Option<usize> {
    if let Some(curr) = option {
        Some(max(curr, val))
    } else { Some(val) }
}