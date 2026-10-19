//! The parked lists that [`super::parked`] replaced, frozen as they were:
//! those of PREVIOUS and NEXT with their clean-ups at 0a4d1528, those of the
//! bounded ONCE and EVENTUALLY windows starting above 0 with their park and
//! release at 1260fd0f. Oracles only: the tests in `parked_tests` compare
//! the operators' key structures with them on every small script.
//!
//! Each module is its file verbatim, over a copy of the key structure it
//! held (the same fields; the PREVIOUS and NEXT parked lists sorted vectors
//! of time points, the ONCE and EVENTUALLY ones sorted vectors of records
//! with the bounds of the band's fast reject).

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

/// The shared park and release of ONCE and EVENTUALLY
/// (`overlap_free_sequences/shared_logic.rs`).
pub mod generic {
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::operators::data_structures::runs::record::{insertion_point, BetaRecord, RunKey};
    use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
    use crate::timeunits::TimeInterval;
    use std::ops::Range;

    #[inline]
    pub fn park_a_b_generic<T: RunKey>(
        parked: &mut Vec<T>,
        min_tp_parked: &mut Option<usize>,
        max_tp_parked: &mut Option<usize>,
        tp: usize,
        new_elem: T,
    ) -> Vec<Range<usize>> {
        *min_tp_parked = min_tp(*min_tp_parked, tp);
        *max_tp_parked = max_tp(*max_tp_parked, tp);
        if parked.is_empty() {
            parked.push(new_elem);
        } else {
            parked.insert(insertion_point(parked, tp), new_elem);
        }
        vec![]
    }

    #[inline]
    pub fn process_unpark_a_b_generic<T: BetaRecord>(
        parked: &mut Vec<T>,
        min_tp_parked: &mut Option<usize>,
        max_tp_parked: &mut Option<usize>,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        range: Range<usize>,
        handle_time: fn(usize, &mut ObservationSequence, TimeInterval) -> Option<Range<usize>>,
    ) -> Vec<(usize, Range<usize>)> {
        let mut pending_updates = Vec::new();
        let mut to_remove = Vec::new();
        for index in range {
            let tp = parked[index].witnesses().1;
            if let Some(new_upper) = handle_time(tp, obs_seq, time_interval) {
                pending_updates.push((tp, new_upper));
                to_remove.push(index);
            }
        }
        let mut offset = 0;
        for index in to_remove {
            parked.remove(index - offset);
            offset += 1;
        }

        if parked.is_empty() {
            *min_tp_parked = None;
            *max_tp_parked = None;
        }

        pending_updates
    }
}

/// ONCE, a window `[a, b]` with `a > 0` (`overlap_free_sequences/past_once/variant_a_b.rs`).
pub mod once_a_b {
    /// The key structure as it was: the parked betas as records, with the
    /// lowest and highest parked since the list was last empty.
    #[derive(Clone, Debug)]
    pub struct BetaSatisfactionA {
        pub satisfactions: Vec<PastSatA>,
        pub parked: Vec<PastSatA>,
        pub min_tp: Option<usize>,
        pub max_tp: Option<usize>,
        pub min_tp_parked: Option<usize>,
        pub max_tp_parked: Option<usize>,
        pub interval: TimeInterval,
    }

    impl BetaSatisfactionA {
        pub fn new(interval: TimeInterval) -> BetaSatisfactionA {
            BetaSatisfactionA {
                satisfactions: Vec::new(),
                parked: Vec::new(),
                min_tp: None,
                max_tp: None,
                min_tp_parked: None,
                max_tp_parked: None,
                interval,
            }
        }

        /// The trait method the ONCE file called, as it was.
        pub fn set_max_tp(&mut self, max_tps: usize) {
            self.max_tp = max_tp(self.max_tp, max_tps);
        }
    }

    use std::ops::Range;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
    use crate::operators::data_structures::observation_sequence::TimeMode::Past;
    use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
    use crate::operators::data_structures::runs::fold::{fold_grouped, insert_run, Pending};
    use crate::operators::data_structures::runs::record::Band;
    use crate::operators::data_structures::runs::rules::Once;
    use super::generic::{park_a_b_generic, process_unpark_a_b_generic};
    use crate::operators::data_structures::overlap_free_sequences::types::PastSatA;
    use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
    use crate::timeunits::TimeInterval;

    pub fn insert_variant_a_b(
        betas: &mut BetaSatisfactionA,
        tp: usize,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let (start, end, init) = process_data_once_a_b(tp, time_interval, obs_seq);
        once_insert_a_b(betas, tp, start, end, init)
    }

    fn process_data_once_a_b(
        tp: usize,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> (usize, usize, bool) {
        match handle_once_time_a_b(tp, obs_seq, interval) {
            Some(range) => (range.start, range.end, true),
            None => (0, 0, false),
        }
    }

    fn once_insert_a_b(
        betas: &mut BetaSatisfactionA,
        tp: usize,
        lowest: usize,
        highest: usize,
        init: bool,
    ) -> Vec<Range<usize>> {
        //park or insert
        if !init {
            return park_a_b_generic(
                &mut betas.parked,
                &mut betas.min_tp_parked,
                &mut betas.max_tp_parked,
                tp,
                PastSatA::new((tp, lowest, highest)),
            );
        }

        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, highest);
        insert_run::<_, Once>(&mut betas.satisfactions, PastSatA::new((tp, lowest, highest)))
    }

    fn process_unpark_once_a_b(
        betas: &mut BetaSatisfactionA,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        range: Range<usize>,
    ) -> Vec<(usize, Range<usize>)> {
        process_unpark_a_b_generic(
            &mut betas.parked,
            &mut betas.min_tp_parked,
            &mut betas.max_tp_parked,
            time_interval,
            obs_seq,
            range,
            handle_once_time_a_b,
        )
    }

    pub fn update_variant_a_b(
        betas: &mut BetaSatisfactionA,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        let sats = run_band(
            relevant_tp.start,
            relevant_tp.end,
            &betas.satisfactions,
            Band::Witnesses,
            betas.min_tp,
            betas.max_tp,
        );
        let parked = run_band(
            relevant_tp.start,
            relevant_tp.end,
            &betas.parked,
            Band::Witnesses,
            betas.min_tp_parked,
            betas.max_tp_parked,
        );

        // the runs first, then the parked betas the band places
        let mut res = match sats {
            Some(span) => process_time_once_a_b(betas, time_interval, obs_seq, span),
            None => Vec::new(),
        };
        if let Some(span) = parked {
            for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, span) {
                res.append(&mut once_insert_a_b(
                    betas,
                    sats_tp,
                    sats_range.start,
                    sats_range.end,
                    true,
                ));
            }
        }
        res
    }

    fn process_time_once_a_b(
        betas: &mut BetaSatisfactionA,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        range: Range<usize>,
    ) -> Vec<Range<usize>> {
        let mut pending = Vec::new();
        for index in range {
            let sat = betas.satisfactions[index].clone();
            let reach = if sat.lowest_tp == sat.highest_tp {
                handle_once_time_a_b(sat.highest_tp, obs_seq, time_interval)
            } else {
                handle_once_time_a_b_2(sat, obs_seq, time_interval)
            };
            if let Some(r) = reach {
                pending.push(Pending::both(index, r.start, r.end));
            }
        }

        let Some(&Pending { highest: Some(last_upper), .. }) = pending.last() else {
            return vec![];
        };
        betas.set_max_tp(last_upper);
        fold_grouped::<_, Once>(&mut betas.satisfactions, &pending)
    }

    fn handle_once_time_a_b(
        beta_tp: usize,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
    ) -> Option<Range<usize>> {
        let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
        match obs_seq.associated_interval_ts_exact(
            up_ts + interval.get_start(),
            low_ts + interval.get_raw_end(),
            Past,
        ) {
            Literal(b) => Some(b..b),
            Interval(a, b) => Some(a..b),
            _ => None,
        }
    }

    fn handle_once_time_a_b_2(
        beta: PastSatA,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
    ) -> Option<Range<usize>> {
        let lower_range = handle_once_time_a_b(beta.lowest_tp, obs_seq, interval);
        let upper_range = handle_once_time_a_b(beta.highest_tp, obs_seq, interval);
        match (lower_range.clone(), upper_range.clone()) {
            (None, None) => None,
            (Some(_), None) => lower_range,
            (None, Some(_)) => upper_range,
            (Some(i), Some(j)) => Some(i.start..j.end),
        }
    }
}

/// EVENTUALLY, a window `[a, b]` with `a > 0`
/// (`overlap_free_sequences/future_eventually/variant_a_b.rs`).
pub mod eventually_a_b {
    /// The key structure as it was: the parked betas as records, with the
    /// lowest and highest parked since the list was last empty.
    #[derive(Clone, Debug)]
    pub struct BetaSatisfactionA {
        pub satisfactions: Vec<FutureSatA>,
        pub parked: Vec<FutureSatA>,
        pub min_tp: Option<usize>,
        pub max_tp: Option<usize>,
        pub min_tp_parked: Option<usize>,
        pub max_tp_parked: Option<usize>,
        pub interval: TimeInterval,
    }

    impl BetaSatisfactionA {
        pub fn new(interval: TimeInterval) -> BetaSatisfactionA {
            BetaSatisfactionA {
                satisfactions: Vec::new(),
                parked: Vec::new(),
                min_tp: None,
                max_tp: None,
                min_tp_parked: None,
                max_tp_parked: None,
                interval,
            }
        }

        /// The trait method the ONCE file called, as it was.
        pub fn set_max_tp(&mut self, max_tps: usize) {
            self.max_tp = max_tp(self.max_tp, max_tps);
        }
    }

    use std::ops::Range;
    use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
    use crate::operators::data_structures::observation_sequence::TimeMode::Future;
    use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
    use crate::operators::data_structures::runs::fold::{fold_grouped, insert_run, Pending};
    use crate::operators::data_structures::runs::record::Band;
    use crate::operators::data_structures::runs::rules::Eventually;
    use super::generic::{park_a_b_generic, process_unpark_a_b_generic};
    use crate::operators::data_structures::overlap_free_sequences::types::FutureSatA;
    use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
    use crate::timeunits::TimeInterval;

    pub fn insert_variant_a_b(
        betas: &mut BetaSatisfactionA,
        tp: usize,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        if tp == 0 {
            return vec![];
        }
        let (start, end, init) = process_data_eventually_a_b(tp, time_interval, obs_seq);
        eventually_insert_a_b(betas, tp, start, end, init)
    }

    fn process_data_eventually_a_b(
        tp: usize,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> (usize, usize, bool) {
        match handle_eventually_time_a_b(tp, obs_seq, interval) {
            Some(range) => (range.start, range.end, true),
            None => (0, 0, false),
        }
    }

    fn eventually_insert_a_b(
        betas: &mut BetaSatisfactionA,
        tp: usize,
        lowest: usize,
        highest: usize,
        init: bool,
    ) -> Vec<Range<usize>> {
        if !init {
            return park_a_b_generic(
                &mut betas.parked,
                &mut betas.min_tp_parked,
                &mut betas.max_tp_parked,
                tp,
                FutureSatA::new((tp, lowest, highest)),
            );
        }

        betas.min_tp = min_tp(betas.min_tp, lowest);
        betas.max_tp = max_tp(betas.max_tp, tp);
        insert_run::<_, Eventually>(&mut betas.satisfactions, FutureSatA::new((tp, lowest, highest)))
    }

    pub fn update_variant_a_b(
        betas: &mut BetaSatisfactionA,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        let sats = run_band(
            relevant_tp.start,
            relevant_tp.end,
            &betas.satisfactions,
            Band::Witnesses,
            betas.min_tp,
            betas.max_tp,
        );
        let parked = run_band(
            relevant_tp.start,
            relevant_tp.end,
            &betas.parked,
            Band::Witnesses,
            betas.min_tp_parked,
            betas.max_tp_parked,
        );

        // the runs first, then the parked betas the band places
        let mut res = match sats {
            Some(span) => process_time_eventually_a_b(betas, time_interval, obs_seq, span),
            None => Vec::new(),
        };
        if let Some(span) = parked {
            for (sats_tp, sats_range) in process_unpark_eventually_a_b(betas, time_interval, obs_seq, span) {
                res.append(&mut eventually_insert_a_b(
                    betas,
                    sats_tp,
                    sats_range.start,
                    sats_range.end,
                    true,
                ));
            }
        }
        res
    }

    fn process_unpark_eventually_a_b(
        betas: &mut BetaSatisfactionA,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        range: Range<usize>,
    ) -> Vec<(usize, Range<usize>)> {
        process_unpark_a_b_generic(
            &mut betas.parked,
            &mut betas.min_tp_parked,
            &mut betas.max_tp_parked,
            time_interval,
            obs_seq,
            range,
            handle_eventually_time_a_b,
        )
    }

    fn process_time_eventually_a_b(
        betas: &mut BetaSatisfactionA,
        time_interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
        range: Range<usize>,
    ) -> Vec<Range<usize>> {
        let mut pending = Vec::new();
        for index in range {
            let sat = betas.satisfactions[index].clone();
            let reach = if sat.lowest_tp == sat.highest_tp {
                handle_eventually_time_a_b(sat.highest_tp, obs_seq, time_interval)
            } else {
                handle_eventually_time_a_b_2(sat, obs_seq, time_interval)
            };
            if let Some(r) = reach {
                pending.push(Pending::both(index, r.start, r.end));
            }
        }

        let Some(&Pending { lowest: Some(first_lower), .. }) = pending.first() else {
            return vec![];
        };
        betas.min_tp = min_tp(betas.min_tp, first_lower);
        fold_grouped::<_, Eventually>(&mut betas.satisfactions, &pending)
    }

    fn handle_eventually_time_a_b(
        beta_tp: usize,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
    ) -> Option<Range<usize>> {
        let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
        if low_ts < interval.get_start() {
            return None;
        }
        let lowest = up_ts.saturating_sub(interval.get_raw_end());
        let highest = low_ts - interval.get_start();
        if lowest > highest {
            return None;
        }
        match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
            Literal(b) => Some(b..b),
            Interval(a, b) => Some(a..b),
            InfinityIntervalsReturn::Empty => None,
        }
    }

    fn handle_eventually_time_a_b_2(
        beta: FutureSatA,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
    ) -> Option<Range<usize>> {
        match (
            handle_eventually_time_a_b(beta.lowest_tp, obs_seq, interval),
            handle_eventually_time_a_b(beta.highest_tp, obs_seq, interval),
        ) {
            (None, None) => None,
            (Some(lower_range), None) => Some(lower_range),
            (None, Some(upper_range)) => Some(upper_range),
            (Some(i), Some(j)) => Some(i.start..j.end),
        }
    }
}
