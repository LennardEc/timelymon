use crate::building_blocks::range_stats::RangeStats;

pub struct TemporalStateCleaner {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregator: RangeStats
}

impl TemporalStateCleaner {

}