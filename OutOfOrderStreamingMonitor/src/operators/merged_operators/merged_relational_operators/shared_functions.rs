use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{find_join_index, join_full, join_left, join_right, JoinPlacing, overlap, OverlapType};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::types::{transmission_range_to_interval, TransmissionRange};

pub fn temporal_inner_join(satisfactions: &mut Vec<SatsIntervals>, tp_min: usize, tp_max: usize, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    let mut results : Vec<TransmissionRange> = Vec::new();
    for range in ranges.into_iter() {
        if range.start() > tp_max || range.end() < tp_min { continue }
        let interval = transmission_range_to_interval(range);
        match find_join_index(&satisfactions, interval) {
            JoinPlacing::Identical => { results.push(range.clone()); }
            JoinPlacing::Overlap(overlap_type) => {
                let tmp_res = match overlap_type {
                    OverlapType::Inside(ind) => {
                        vec![overlap(interval, satisfactions[ind])]
                    }
                    OverlapType::LeftOverlapping(ind) => {
                        join_left(interval, satisfactions, ind)
                    }
                    OverlapType::FullOverlapping(ind) => {
                        join_full(interval, satisfactions, ind)
                    }
                    OverlapType::RightOverlapping(ind) => {
                        join_right(interval, satisfactions, ind)
                    }
                };
                let mut res = ranges_to_transmission_range(tmp_res);
                if !res.is_empty() { results.append(&mut res) }
            }
            JoinPlacing::Ignore => {}
        }
    }
    results
}