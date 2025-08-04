use std::cmp::max;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{find_join_index, join_full, join_left, join_right, JoinPlacing, overlap, OverlapType};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::timeunits::TimeInterval;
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

pub struct SafeCleanUp {
    lhs: OperatorTyp,
    rhs: OperatorTyp
}

impl SafeCleanUp {
    pub fn init(lhs: OperatorTyp, rhs: OperatorTyp) -> SafeCleanUp {
        SafeCleanUp { lhs, rhs }
    }

    pub fn safe_clean_up(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> Option<usize> {
        fn _op_is_future(op: OperatorTyp) -> bool { if let OperatorTyp::FutureOp(_) = op { true } else { false } }
        fn _unwrap_future_interval(op: OperatorTyp) -> TimeInterval { if let OperatorTyp::FutureOp(t) = op { t } else { panic!("Only callable on OperatorTyp::FutureOp") } }

        let lhs_is_future = _op_is_future(self.lhs.clone());
        let rhs_is_future = _op_is_future(self.rhs.clone());

        if lhs_is_future || rhs_is_future {
            let future_reach = if lhs_is_future && rhs_is_future {
                let lhs_interval = _unwrap_future_interval(self.lhs.clone());
                let rhs_interval = _unwrap_future_interval(self.rhs.clone());
                if lhs_interval.is_infinite() || rhs_interval.is_infinite() { return None }
                max(lhs_interval.get_raw_end(), rhs_interval.get_raw_end())
            } else {
                let interval = if lhs_is_future {
                    _unwrap_future_interval(self.lhs.clone())
                } else {
                    _unwrap_future_interval(self.rhs.clone())
                };
                if interval.is_infinite() { return None }
                interval.get_raw_end()
            };

            safe_cut_off(frontier_tp, future_reach, obs_seq)
        } else { Some(frontier_tp) }
    }
}