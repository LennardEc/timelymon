//! The parked lists of PREVIOUS and NEXT and their clean-ups, which
//! [`super::parked`] replaced, frozen as they were at 0a4d1528. Oracles
//! only: the tests in `parked_tests` compare the operators' key structures
//! with them on every small script.
//!
//! Each module is its file verbatim, over a copy of the key structure it
//! held (the same fields, the parked list a sorted vector of time points).

#![allow(clippy::all)]

/// PREVIOUS (`overlap_free_sequences/past_prev/variant_general.rs`).
pub mod prev {
    pub struct PrevSatisfactionsGeneral {
        pub satisfactions: Vec<PrevSatA>,
        pub parked: Vec<usize>,
        pub interval: TimeInterval,
    }

    use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::CleanUpReport;
    use crate::operators::data_structures::observation_sequence::{
        InfinityIntervalsReturn, ObservationSequence, TimeSeq,
    };
    use crate::operators::data_structures::overlap_free_sequences::types::PrevSatA;
    use crate::operators::data_structures::runs::record::neighbours;
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::data_structures::types::CleanUp::Keep;
    use crate::operators::past_temporal::past_shared_functionalities::mem_since;
    use crate::timeunits::TimeInterval;
    use std::ops::Range;

    pub fn prev_general_insert(
        betas: &mut PrevSatisfactionsGeneral,
        tp: usize,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        if let Some(init) = compute_satisfaction(tp, time_interval, obs_seq) {
            if init {
                insert_into_sats(betas, tp)
            } else {
                insert_into_park(betas, tp)
            }
        } else {
            vec![]
        }
    }

    pub fn compute_satisfaction(
        tp: usize,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Option<bool> {
        let successor = tp + 1;
        match obs_seq.associated_interval_tp(tp) {
            InfinityIntervalsReturn::Literal(exact_tp_ts) => {
                match obs_seq.associated_interval_tp(successor) {
                    InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                        if mem_since(exact_tp_ts, exact_succ_ts, interval) {
                            Some(true)
                        } else {
                            None
                        }
                    }
                    InfinityIntervalsReturn::Interval(low_inexact, up_inexact) => {
                        let low_in = mem_since(exact_tp_ts, low_inexact, interval);
                        let low_up = mem_since(exact_tp_ts, up_inexact, interval);
                        if low_in && low_up {
                            Some(true)
                        } else {
                            Some(false)
                        }
                    }
                    InfinityIntervalsReturn::Empty => Some(false),
                }
            }
            InfinityIntervalsReturn::Interval(lower_ts, upper_ts) => {
                match obs_seq.associated_interval_tp(successor) {
                    InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                        let low = mem_since(lower_ts, exact_succ_ts, interval);
                        let up = mem_since(upper_ts, exact_succ_ts, interval);
                        let upper_is_lower = !interval.is_infinite()
                            && upper_ts + interval.get_raw_end() < exact_succ_ts;
                        let lower_is_upper = lower_ts + interval.get_start() > exact_succ_ts;
                        if upper_is_lower || lower_is_upper {
                            None
                        } else {
                            if low && up {
                                Some(true)
                            } else {
                                Some(false)
                            }
                        }
                    }
                    InfinityIntervalsReturn::Interval(_low_inexact, _up_inexact) => Some(false),
                    InfinityIntervalsReturn::Empty => Some(false),
                }
            }
            InfinityIntervalsReturn::Empty => Some(false),
        }
    }

    fn insert_into_park(betas: &mut PrevSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
        let pos = betas.parked.binary_search(&tp).unwrap_or_else(|e| e);
        betas.parked.insert(pos, tp);
        vec![]
    }

    fn insert_into_sats(betas: &mut PrevSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
        let highest = tp + 1;
        if betas.satisfactions.is_empty() {
            betas.satisfactions.push(PrevSatA::new((tp, highest)));
            return vec![highest..highest + 1];
        }

        let (opt_pred, opt_succ) = neighbours(&betas.satisfactions, tp);
        let pred_overlap = if opt_pred.is_some() {
            let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().highest;
            highest == tp
        } else {
            false
        };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let succ_tp = betas.satisfactions.get(opt_succ.unwrap()).unwrap().tp;
            highest == succ_tp
        } else {
            false
        };

        if !pred_overlap && !succ_overlap {
            let index = if has_succ {
                opt_succ.unwrap()
            } else {
                opt_pred.unwrap() + 1
            };
            betas
                .satisfactions
                .insert(index, PrevSatA::new((tp, highest)));
            vec![highest..highest + 1]
        } else if pred_overlap && !succ_overlap {
            let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
            let range = pred.highest + 1..highest + 1;
            pred.highest = highest;
            vec![range]
        } else if !pred_overlap && succ_overlap {
            let succ = betas.satisfactions.get_mut(opt_succ.unwrap()).unwrap();
            succ.tp = tp;
            vec![highest..highest + 1]
        } else {
            let succ = betas.satisfactions.remove(opt_succ.unwrap());
            let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
            pred.highest = succ.highest;
            vec![highest..highest + 1]
        }
    }

    pub fn prev_general_update(
        betas: &mut PrevSatisfactionsGeneral,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        unpark_sats(betas, time_interval, obs_seq, relevant_tp)
            .into_iter()
            .map(|unparked| insert_into_sats(betas, unparked))
            .flatten()
            .collect()
    }

    fn unpark_sats(
        betas: &mut PrevSatisfactionsGeneral,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<usize> {
        // Only the parked slice inside the relevant range needs probing, not every
        // timepoint of the range.
        let lo = betas.parked.partition_point(|p| *p < relevant_tp.start);
        let hi = betas.parked.partition_point(|p| *p <= relevant_tp.end);

        let mut results: Vec<usize> = Vec::new();
        let mut keep_back = Vec::new();
        for tp in betas.parked.drain(lo..hi) {
            match compute_satisfaction(tp, time_interval, obs_seq) {
                Some(true) => {
                    if results.last() != Some(&tp) {
                        results.push(tp);
                    }
                }
                Some(false) => keep_back.push(tp),
                None => {}
            }
        }
        betas.parked.splice(lo..lo, keep_back);

        results
    }

    pub fn clean_up(
        betas: &mut PrevSatisfactionsGeneral,
        frontier_tp: usize,
        state: &mut impl CleanUpReport,
    ) -> CleanUp {
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(prev) = betas.satisfactions.get(running_index) {
                if prev.tp < frontier_tp {
                    up_opt = Some(running_index);
                } else {
                    break;
                }
            } else {
                break;
            }
            if running_index < betas.satisfactions.len() {
                running_index += 1;
            } else {
                break;
            }
        }

        if let Some(up) = up_opt {
            if up + 1 == betas.satisfactions.len() {
                state.register_remove();
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions.drain(..=up);
                state.register_modified();
                Keep
            }
        } else {
            state.register_nothing();
            Keep
        }
    }
}

/// NEXT (`overlap_free_sequences/future_next/variant_general.rs`).
pub mod next {
    pub struct NextSatisfactionsGeneral {
        pub satisfactions: Vec<NextSat>,
        pub parked: Vec<usize>,
        pub interval: TimeInterval,
    }

    use std::ops::Range;
    use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use crate::operators::data_structures::runs::record::neighbours;
    use crate::operators::data_structures::overlap_free_sequences::types::{NextSat};
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::future_temporal::future_shared_functionalities::mem_until;
    use crate::timeunits::TimeInterval;

    pub fn next_general_insert(
        betas: &mut NextSatisfactionsGeneral,
        tp: usize,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        if tp == 0 {
            return vec![];
        }
        if let Some(init) = compute_satisfaction(tp, time_interval, obs_seq) {
            if init {
                insert_into_sats(betas, tp)
            } else {
                insert_into_park(betas, tp)
            }
        } else {
            vec![]
        }
    }

    pub fn compute_satisfaction(
        tp: usize,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Option<bool> {
        let predecessor = tp - 1;
        match obs_seq.associated_interval_tp(tp) {
            InfinityIntervalsReturn::Literal(exact_tp_ts) => {
                match obs_seq.associated_interval_tp(predecessor) {
                    InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                        if mem_until(exact_tp_ts, exact_succ_ts, interval) {
                            Some(true)
                        } else {
                            None
                        }
                    }
                    InfinityIntervalsReturn::Interval(low_inexact, up_inexact) => {
                        let low_in = mem_until(exact_tp_ts, low_inexact, interval);
                        let low_up = mem_until(exact_tp_ts, up_inexact, interval);
                        if low_in && low_up {
                            Some(true)
                        } else {
                            Some(false)
                        }
                    }
                    InfinityIntervalsReturn::Empty => Some(false),
                }
            }
            InfinityIntervalsReturn::Interval(lower_ts, upper_ts) => {
                match obs_seq.associated_interval_tp(predecessor) {
                    InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                        let low = mem_until(lower_ts, exact_succ_ts, interval);
                        let up = mem_until(upper_ts, exact_succ_ts, interval);

                        let lower_is_higher = !interval.is_infinite()
                            && lower_ts > exact_succ_ts + interval.get_raw_end();
                        let higher_is_higher = exact_succ_ts + interval.get_start() > upper_ts;
                        if lower_is_higher || higher_is_higher {
                            None
                        } else {
                            if low && up {
                                Some(true)
                            } else {
                                Some(false)
                            }
                        }
                    }
                    InfinityIntervalsReturn::Interval(_low_inexact, _up_inexact) => Some(false),
                    InfinityIntervalsReturn::Empty => Some(false),
                }
            }
            InfinityIntervalsReturn::Empty => Some(false),
        }
    }

    fn insert_into_park(betas: &mut NextSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
        let pos = betas.parked.binary_search(&tp).unwrap_or_else(|e| e);
        betas.parked.insert(pos, tp);
        vec![]
    }

    fn insert_into_sats(betas: &mut NextSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
        let lowest = tp - 1;
        if betas.satisfactions.is_empty() {
            betas.satisfactions.push(NextSat::new((tp, lowest)));
            return vec![lowest..tp];
        }

        let (opt_pred, opt_succ) = neighbours(&betas.satisfactions, tp);
        let pred_overlap = if opt_pred.is_some() {
            let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().tp;
            highest == lowest
        } else {
            false
        };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let lowest = betas.satisfactions.get(opt_succ.unwrap()).unwrap().lowest;
            tp == lowest
        } else {
            false
        };

        if !pred_overlap && !succ_overlap {
            // trivial insert no overlap
            let index = if has_succ {
                opt_succ.unwrap()
            } else {
                opt_pred.unwrap() + 1
            };
            betas
                .satisfactions
                .insert(index, NextSat::new((tp, lowest)));
            vec![lowest..tp]
        } else if pred_overlap && !succ_overlap {
            let pred = &mut betas.satisfactions[opt_pred.unwrap()];
            let range = pred.tp..tp;
            pred.tp = tp;
            vec![range]
        } else if !pred_overlap && succ_overlap {
            let succ = &mut betas.satisfactions[opt_succ.unwrap()];
            succ.lowest = lowest;
            vec![lowest..tp]
        } else {
            let succ = betas.satisfactions.remove(opt_succ.unwrap());
            let pred = &mut betas.satisfactions[opt_pred.unwrap()];
            pred.tp = succ.tp;
            vec![lowest..tp]
        }
    }

    pub fn next_general_update(
        betas: &mut NextSatisfactionsGeneral,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        let mut result = Vec::new();
        for unparked_tp in unpark_sats(betas, time_interval, obs_seq, relevant_tp) {
            result.append(&mut insert_into_sats(betas, unparked_tp))
        }
        result
    }

    fn unpark_sats(
        betas: &mut NextSatisfactionsGeneral,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<usize> {
        // Only the parked slice inside the relevant range needs probing, not every
        // timepoint of the range.
        let lo = betas.parked.partition_point(|p| *p < relevant_tp.start);
        let hi = betas.parked.partition_point(|p| *p <= relevant_tp.end);

        let mut results: Vec<usize> = Vec::new();
        let mut keep_back = Vec::new();
        for tp in betas.parked.drain(lo..hi) {
            match compute_satisfaction(tp, time_interval, obs_seq) {
                Some(true) => {
                    if results.last() != Some(&tp) {
                        results.push(tp);
                    }
                }
                Some(false) => keep_back.push(tp),
                None => {}
            }
        }
        betas.parked.splice(lo..lo, keep_back);

        results
    }

    pub fn clean_up(betas: &mut NextSatisfactionsGeneral, frontier_tp: usize) -> CleanUp {
        let mut running_index = 0usize;
        let mut opt_up: Option<usize> = None;

        loop {
            if let Some(prev) = betas.satisfactions.get(running_index) {
                if prev.lowest <= frontier_tp {
                    opt_up = Some(running_index);
                } else {
                    break;
                }
            } else {
                break;
            }
            if running_index < betas.satisfactions.len() {
                running_index += 1
            } else {
                break;
            }
        }

        if let Some(up) = opt_up {
            if up + 1 == betas.satisfactions.len() {
                if betas.parked.is_empty() {
                    CleanUp::CleanUp
                } else {
                    let _ = betas.satisfactions.clear();
                    CleanUp::Keep
                }
            } else {
                let _ = betas.satisfactions.drain(0..=up);
                CleanUp::Keep
            }
        } else {
            CleanUp::Keep
        }
    }
}
