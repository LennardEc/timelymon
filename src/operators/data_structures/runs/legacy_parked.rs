//! The parked lists that [`super::parked`] replaced, frozen as they were:
//! those of PREVIOUS and NEXT with their clean-ups at 0a4d1528, those of the
//! bounded ONCE and EVENTUALLY windows starting above 0 with their park and
//! release at 1260fd0f; the parked points that the parked runs replaced,
//! with the four operators' park, release and clean-up of them, at ddfbb769
//! (`points`); and the parked lists of SINCE, UNTIL and their negations with
//! a window starting above 0, with every walk over them, at ddfbb769
//! (`seqs`). Oracles only: the tests in `parked_tests` compare the
//! operators' key structures and walks with the parked lists, the tests of
//! `parked` the parked runs with the parked points and lists.
//!
//! The PREVIOUS, NEXT, ONCE and EVENTUALLY modules are their files verbatim,
//! over a copy of the key structure each held (the same fields; the PREVIOUS
//! and NEXT parked lists sorted vectors of time points, the ONCE and
//! EVENTUALLY ones sorted vectors of records with the bounds of the band's
//! fast reject). `seqs` gathers the walks of SINCE, UNTIL and their negations
//! from their files without their comments, over copies of the subscribers
//! and of the key fields the walks read (`Key`).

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

/// The parked points that [`super::parked::Parked`] replaced
/// (`runs/parked.rs`), and how the four operators that kept them released
/// them, as they were at ddfbb769. Those operators parked a waiting beta with
/// `ParkedPoints::park` and cleaned up with `ParkedPoints::drop_dead`. The
/// band the points read is the band over record lists frozen in `legacy`,
/// the one of that time.
pub mod points {
    use crate::operators::data_structures::runs::legacy::band::band_span;
    use crate::operators::data_structures::runs::parked::Probe;
    use crate::operators::data_structures::runs::record::{Band, BetaRecord, RunKey};
    use std::ops::Range;

    /// PREVIOUS and NEXT on a time message (`prev_general_update`,
    /// `next_general_update`).
    pub fn release_within<P>(
        parked: &mut ParkedPoints,
        relevant_tp: Range<usize>,
        probe: impl FnMut(usize) -> Probe<P>,
    ) -> Vec<(usize, P)> {
        // the parked points from the range's start up to its end, both included
        let span = parked.within(relevant_tp.start, relevant_tp.end);
        parked.release(span, probe)
    }

    /// ONCE and EVENTUALLY with a window `[a, b]`, `a > 0`, on a time message
    /// (`update_variant_a_b`).
    pub fn release_band<P>(
        parked: &mut ParkedPoints,
        relevant_tp: Range<usize>,
        probe: impl FnMut(usize) -> Probe<P>,
    ) -> Vec<(usize, P)> {
        match parked.band(relevant_tp.start, relevant_tp.end) {
            Some(indices) => parked.release(indices, probe),
            None => Vec::new(),
        }
    }

    /// The parked time points of one key, ascending, each once.
    ///
    /// A beta that arrives twice at the same time point (an operator upstream
    /// can emit a position twice) is parked once: a probe answers both the same.
    ///
    /// PREVIOUS and NEXT release the points inside a band of time points
    /// ([`ParkedPoints::within`]). ONCE and EVENTUALLY release by the band rule
    /// of their run lists ([`ParkedPoints::band`]): the band skips the list when
    /// it lies outside the span of the points parked since the list was last
    /// empty, a span that a leaving point does not narrow; inside that span, a
    /// band that meets no point selects the last point below it or the first
    /// above it ([`Band::Witnesses`]).
    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct ParkedPoints {
        points: Vec<usize>,
        /// The lowest and the highest point parked since the list was last
        /// empty; `None` exactly when the list is empty.
        span: Option<(usize, usize)>,
    }

    impl ParkedPoints {
        pub fn new() -> ParkedPoints {
            ParkedPoints::default()
        }

        /// No point waits: with no run left either, the key is finished.
        pub fn is_empty(&self) -> bool {
            self.points.is_empty()
        }

        pub fn len(&self) -> usize {
            self.points.len()
        }

        /// The earliest parked point.
        pub fn first(&self) -> Option<usize> {
            self.points.first().copied()
        }

        /// The parked points, ascending.
        pub fn as_slice(&self) -> &[usize] {
            &self.points
        }

        /// Parks `tp`; a point that is parked already stays parked once.
        pub fn park(&mut self, tp: usize) {
            if let Err(at) = self.points.binary_search(&tp) {
                self.points.insert(at, tp);
            }
            self.span = Some(self.span.map_or((tp, tp), |(lo, hi)| (lo.min(tp), hi.max(tp))));
            self.changed();
        }

        /// Whether the band `[lo, hi]` skips the list (see the type).
        pub fn band_rejects(&self, lo: usize, hi: usize) -> bool {
            self.span.map_or(true, |(first, last)| hi < first || lo > last)
        }

        /// An edge such that every band starting above it skips the list: the
        /// top of the span, 0 for an empty list.
        pub fn band_edge(&self) -> usize {
            self.span.map_or(0, |(_, last)| last)
        }

        /// The points the band `[lo, hi]` selects (see the type), as an index
        /// range for [`ParkedPoints::release`].
        pub fn band(&self, lo: usize, hi: usize) -> Option<Range<usize>> {
            if self.band_rejects(lo, hi) {
                return None;
            }
            band_span(&self.points, Band::Witnesses, lo, hi)
        }

        /// The points in `[lo, hi]`, as an index range.
        pub fn within(&self, lo: usize, hi: usize) -> Range<usize> {
            let from = self.points.partition_point(|p| *p < lo);
            let to = self.points.partition_point(|p| *p <= hi);
            from..to.max(from)
        }

        /// Probes the points at the index range `indices`, ascending: a placed
        /// or a dead point leaves the list, a waiting one stays. Returns the
        /// placed points, each with what placing it needs, ascending.
        pub fn release<P>(&mut self, indices: Range<usize>, mut probe: impl FnMut(usize) -> Probe<P>) -> Vec<(usize, P)> {
            let mut placed = Vec::new();
            let mut kept = indices.start;
            for at in indices.clone() {
                let tp = self.points[at];
                match probe(tp) {
                    Probe::Placed(p) => placed.push((tp, p)),
                    Probe::Waiting => {
                        self.points[kept] = tp;
                        kept += 1;
                    }
                    Probe::Dead => {}
                }
            }
            self.points.drain(kept..indices.end);
            self.changed();
            placed
        }

        /// Probes every point and drops the dead ones (the clean-up). A placed
        /// point stays: the clean-up emits nothing, an update that reaches the
        /// point places it.
        pub fn drop_dead<P>(&mut self, mut probe: impl FnMut(usize) -> Probe<P>) {
            self.points.retain(|tp| !matches!(probe(*tp), Probe::Dead));
            self.changed();
        }

        /// Ends every change: a list left empty forgets its span, then the
        /// check.
        fn changed(&mut self) {
            if self.points.is_empty() {
                self.span = None;
            }
            self.check();
        }

        /// The points ascend strictly and lie in the span, which is unset exactly
        /// when no point is left (checked in debug builds, in the library's unit
        /// tests and under the `checks` feature).
        #[inline(always)]
        fn check(&self) {
            #[cfg(any(test, debug_assertions, feature = "checks"))]
            {
                if let Some(i) = self.points.windows(2).position(|p| p[0] >= p[1]) {
                    panic!("parked points {} and {} at {i} and {} do not ascend", self.points[i], self.points[i + 1], i + 1);
                }
                match (self.points.first(), self.points.last(), self.span) {
                    (None, None, None) => {}
                    (Some(first), Some(last), Some((lo, hi))) if lo <= *first && *last <= hi => {}
                    (first, last, span) => panic!("parked points from {first:?} to {last:?} with the span {span:?}"),
                }
            }
        }
    }

    /// A parked point is a record of the one beta at it, for the band rule of
    /// the run lists.
    impl RunKey for usize {
        fn search_key(&self) -> usize {
            *self
        }
    }

    impl BetaRecord for usize {
        fn witnesses(&self) -> (usize, usize) {
            (*self, *self)
        }
    }

}

/// The parked lists of SINCE, UNTIL and their negations with a window that
/// starts above 0, which [`super::parked::Parked`] replaced, and every walk
/// over them, as they were at ddfbb769 (comments left out). A list is a
/// vector of `(tp, seq)` entries ascending by time point; a beta parked again
/// is a copy before every copy of its time point (`insert_into_park`), and
/// the bands select entries as records (`select`, over the band frozen in
/// `legacy`). The walks are the unparks of the alpha and time paths, the
/// activation walks of the negations, the clean-ups, and UNTIL's due visits
/// and end-of-stream flush, over copies of the subscribers with the same
/// fields and of the key fields the walks read (`Key`).
pub mod seqs {
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiPartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA, PastSatA, PastSeqA};
    use crate::operators::data_structures::runs::legacy::band::band_span;
    use crate::operators::data_structures::runs::record::{insertion_point, Band, BetaRecord};
    use crate::parser::formula_syntax_tree::Constant;
    use crate::timeunits::TimeInterval;
    use crate::types::{Intervals, Valuation};
    use std::cmp::{max, min};
    use std::ops::Range;

    /// A subscriber of a past window as it was: its runs and its parked list.
    #[derive(Clone, Debug)]
    pub struct PastSatsA {
        pub satisfactions: Vec<PastSatA>,
        pub parked: Vec<PastSeqA>,
        pub min_tp: Option<usize>,
        pub max_tp: Option<usize>,
    }

    impl PastSatsA {
        pub fn exact_min_tp(&self) -> Option<usize> {
            self.satisfactions
                .first()
                .map(|s| s.prev_tp)
                .into_iter()
                .chain(self.parked.first().map(|p| p.tp))
                .min()
        }
    }

    /// A subscriber of a future window as it was.
    #[derive(Clone, Debug)]
    pub struct FutureSatsA {
        pub satisfactions: Vec<FutureSatA>,
        pub parked: Vec<FutureSeqA>,
        pub min_tp: Option<usize>,
        pub max_tp: Option<usize>,
    }

    impl FutureSatsA {
        pub fn exact_min_tp(&self) -> Option<usize> {
            self.satisfactions
                .first()
                .map(|s| s.prev_tp)
                .into_iter()
                .chain(self.parked.first().map(|p| p.tp))
                .min()
        }
    }

    /// The fields of a key structure that the walks read: its alpha
    /// sequence, its subscribers and its window.
    pub struct Key<A, S> {
        pub satisfactions: A,
        pub subscribers: HashMap<Valuation, S>,
        pub interval: TimeInterval,
    }

    /// The entries `band` selects for `iv`, as an index range
    /// (`shared_logic::select`).
    pub fn select<R: BetaRecord>(runs: &[R], band: Band, iv: Intervals) -> Option<Range<usize>> {
        let (lo, hi) = iv.flatten();
        band_span(runs, band, lo, hi)
    }

    pub mod since {
        //! SINCE [a,b], with the park that every past window starting above
        //! 0 shares (`past_shared_functions.rs`, `past_since/variant_a_b.rs`).

        use super::*;
        use crate::operators::data_structures::observation_sequence::InfinityIntervals;
        use crate::operators::data_structures::observation_sequence::TimeMode::Past;
        use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::trim_dead_alpha;
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
        use crate::operators::data_structures::types::{combined_verdict, CleanUp};
        use crate::operators::data_structures::types::CleanUp::Keep;

        pub fn insert_into_park(sats: &mut PastSatsA, sat: PastSeqA) -> Vec<Range<usize>> {
            sats.parked.insert(insertion_point(&sats.parked, sat.tp), sat);
            vec![]
        }

        pub fn unpark_sats(
            sats: &mut PastSatsA,
            span: Range<usize>,
            new_interval: Intervals,
            interval: TimeInterval,
            obs_seq: &mut ObservationSequence,
        ) -> Vec<PastSatA> {
            let (lower, upper) = new_interval.flatten();
            let mut to_remove = Vec::new();
            let mut new_sats = Vec::new();

            for index in span {
                let Some(sat) = sats.parked.get_mut(index) else { continue; };

                let not_connect = (sat.seq < lower && sat.seq + 1 != lower) || sat.seq > upper;
                let not_relevant = lower >= sat.tp && sat.tp >= upper;
                if not_relevant || not_connect {
                    continue;
                }

                sat.seq = max(upper, sat.seq);
                let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) else { continue; };

                let adj_new_low = max(new_low, sat.tp);
                let adj_new_up = min(new_up, sat.seq);
                let to_high = adj_new_low > new_up || adj_new_up > new_up;
                let to_low = adj_new_low < new_low || adj_new_up < new_low;
                if to_high || to_low { continue; }

                new_sats.push(PastSatA {
                    prev_tp: sat.tp,
                    current_tp: sat.tp,
                    lowest_out: adj_new_low,
                    seq: sat.seq,
                    highest_out: adj_new_up,
                });
                to_remove.push(index);
            }

            for i in to_remove.into_iter().rev() { sats.parked.remove(i); }
            new_sats
        }

        pub fn insert_alpha_compute_sat(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
        ) -> Option<(usize, usize)> {
            let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
            match obs_seq.associated_interval_ts_exact(
                up_ts + interval.get_start(),
                low_ts + interval.get_raw_end(),
                Past,
            ) {
                InfinityIntervalsReturn::Literal(b) => Some((b, b)),
                InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
                _ => None,
            }
        }

        pub fn clean_up(
            beta_alpha: &mut Key<PartialSequence, PastSatsA>,
            frontier_tp: usize,
            obs_seq: &mut ObservationSequence,
        ) -> CleanUp {
            fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
                if let InfinityIntervals::Literal(_, ts) = ii {
                    Some(ts)
                } else {
                    None
                }
            }

            let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
            let has_gap = has_gap_opt.is_some();

            let frontier_ts_opt = _extract_ts(obs_seq.interval_at(frontier_tp));

            if frontier_ts_opt.is_none() {
                return Keep;
            }

            let frontier_ts = frontier_ts_opt.unwrap();

            beta_alpha.subscribers.retain(|_, subs| {
                drain_expired_sats_prefix(
                    &mut subs.satisfactions,
                    &mut subs.min_tp,
                    |sub| {
                        if has_gap && sub.seq < has_gap_opt.unwrap() {
                            true
                        } else if sub.current_tp < frontier_tp {
                            let beta_ts = _extract_ts(
                                obs_seq.interval_at_capped(sub.current_tp, frontier_tp),
                            )
                            .unwrap();
                            beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts
                        } else {
                            false
                        }
                    },
                    |fs| fs.prev_tp,
                );
                subs.parked.retain(|p| {
                    if p.tp >= frontier_tp {
                        return true;
                    }
                    match _extract_ts(obs_seq.interval_at_capped(p.tp, frontier_tp)) {
                        Some(p_ts) => p_ts + beta_alpha.interval.get_raw_end() >= frontier_ts,
                        None => true,
                    }
                });
                if let Some(p) = subs.parked.first() {
                    subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                }
                !subs.satisfactions.is_empty() || !subs.parked.is_empty()
            });
            let verdict = if beta_alpha.subscribers.is_empty() {
                CleanUp::CleanUp
            } else {
                Keep
            };

            let min_tps = beta_alpha
                .subscribers
                .values()
                .flat_map(|subs| {
                    subs.satisfactions
                        .first()
                        .map(|s| s.prev_tp)
                        .into_iter()
                        .chain(subs.parked.iter().map(|p| p.tp.min(p.seq)).min())
                })
                .min()
                .unwrap_or(usize::MAX);

            trim_dead_alpha(&mut beta_alpha.satisfactions, min_tps, frontier_tp);
            combined_verdict(
                verdict,
                if beta_alpha.satisfactions.satisfactions.is_empty() {
                    CleanUp::CleanUp
                } else {
                    Keep
                },
            )
        }
    }

    pub mod since_inf {
        //! SINCE [a,*) (`past_since/variant_a_inf.rs`).

        use super::*;
        use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{insert_beta_relevant_sequence, trim_dead_alpha};
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
        use crate::operators::data_structures::types::{combined_verdict, CleanUp};
        use crate::operators::data_structures::types::CleanUp::Keep;
        use crate::types::Intervals::{Interval, Literal};

        pub fn unpark_sats(
            sats: &mut PastSatsA,
            span: Range<usize>,
            new_interval: Intervals,
            interval: TimeInterval,
            obs_seq: &mut ObservationSequence,
        ) -> Vec<PastSatA> {
            let (lower, upper) = new_interval.flatten();
            let mut to_remove = Vec::new();
            let mut new_sats = Vec::new();

            for index in span {
                let Some(sat) = sats.parked.get_mut(index) else {
                    continue;
                };

                let not_connects = (sat.seq < lower && sat.seq + 1 != lower) || sat.seq > upper;
                if not_connects {
                    continue;
                }

                sat.seq = max(upper, sat.seq);
                let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) else {
                    continue;
                };

                let adj_new_low = max(new_low, sat.tp);
                if adj_new_low < new_low || sat.seq < new_low {
                    continue;
                }

                new_sats.push(PastSatA {
                    prev_tp: sat.tp,
                    current_tp: sat.tp,
                    lowest_out: adj_new_low,
                    seq: sat.seq,
                    highest_out: sat.seq,
                });
                to_remove.push(index);
            }

            for i in to_remove.into_iter().rev() { sats.parked.remove(i); }
            new_sats
        }

        pub fn insert_alpha_compute_sat(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
        ) -> Option<usize> {
            let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
            match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
                InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
                _ => None,
            }
        }

        pub fn parked_owes(
            alphas: &PartialSequence,
            obs_seq: &mut ObservationSequence,
            a: usize,
            parked: &PastSeqA,
            frontier_tp: usize,
        ) -> bool {
            let reach = match insert_beta_relevant_sequence(alphas, parked.tp) {
                Interval(_, end) => end,
                Literal(_) => parked.tp,
            };
            if reach >= frontier_tp {
                return true;
            }
            match (
                obs_seq.new_associated_interval_tp(parked.tp),
                obs_seq.new_associated_interval_tp(reach),
            ) {
                (Some((beta_ts, _)), Some((_, reach_ts))) => reach_ts >= beta_ts.saturating_add(a),
                _ => true,
            }
        }

        pub fn clean_up(
            beta_alpha: &mut Key<PartialSequence, PastSatsA>,
            frontier_tp: usize,
            obs_seq: &mut ObservationSequence,
        ) -> CleanUp {
            let alpha_empty = beta_alpha.satisfactions.is_empty();
            let alpha_gap = alpha_empty || beta_alpha.satisfactions.has_gap(frontier_tp).is_some();
            let verdict = if alpha_gap {
                let alphas = &beta_alpha.satisfactions;
                let a = beta_alpha.interval.get_start();
                beta_alpha.subscribers.retain(|_, subs| {
                    drain_expired_sats_prefix(
                        &mut subs.satisfactions,
                        &mut subs.min_tp,
                        |sub| sub.current_tp < frontier_tp && sub.seq < frontier_tp,
                        |fs| fs.prev_tp,
                    );
                    let parked_before = subs.parked.len();
                    subs.parked.retain(|parked| parked_owes(alphas, obs_seq, a, parked, frontier_tp));
                    if subs.parked.len() != parked_before {
                        subs.min_tp = subs.exact_min_tp();
                    }
                    if let Some(p) = subs.parked.first() {
                        subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                    }
                    !subs.satisfactions.is_empty() || !subs.parked.is_empty()
                });
                if beta_alpha.subscribers.is_empty() {
                    CleanUp::CleanUp
                } else {
                    Keep
                }
            } else {
                Keep
            };

            let min_tps = beta_alpha
                .subscribers
                .values()
                .flat_map(|subs| {
                    subs.satisfactions
                        .first()
                        .map(|s| s.prev_tp)
                        .into_iter()
                        .chain(subs.parked.iter().map(|p| p.tp.min(p.seq)).min())
                })
                .min()
                .unwrap_or(usize::MAX);

            trim_dead_alpha(&mut beta_alpha.satisfactions, min_tps, frontier_tp);
            combined_verdict(
                verdict,
                if beta_alpha.satisfactions.satisfactions.is_empty() {
                    CleanUp::CleanUp
                } else {
                    Keep
                },
            )
        }
    }

    pub mod neg_since {
        //! NOT SINCE [a,b], with the activation walk that [a,*) shares
        //! (`past_shared_functions.rs`, `past_neg_since/variant_a_b.rs`).

        use super::*;
        use crate::operators::data_structures::observation_sequence::InfinityIntervals;
        use crate::operators::data_structures::observation_sequence::TimeMode::Past;
        use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
        use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::alpha_clean_up;
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, time_update_neg};
        use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
        use crate::operators::data_structures::runs::rules::{NotSince, Since};
        use crate::operators::data_structures::types::{combined_verdict, CleanUp};
        use crate::operators::data_structures::types::CleanUp::Keep;
        use crate::progress::settled::SettledCut;
        use std::cmp::max;

        pub fn compute_beta_neg_a<F>(
            subscribers: &mut HashMap<Vec<Constant>, PastSatsA>,
            alpha_sats: &mut AntiPartialSequence,
            interval: TimeInterval,
            cut: &SettledCut,
            obs_seq: &mut ObservationSequence,
            compute_sats: F,
        ) -> Vec<(Valuation, Vec<Range<usize>>)>
        where
            F: Fn(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>,
        {
            let mut result = Vec::new();
            for (tuple, beta) in subscribers.iter_mut() {
                let mut remove: Vec<(usize, usize, usize)> = Vec::new();
                for (index, b) in beta.parked.iter().enumerate() {
                    if b.tp >= cut.scan_end() {
                        break;
                    }
                    // A beta waits for its own time point's timestamp, as the
                    // live walk's has since that rule came in.
                    if crate::operators::past_temporal::past_operators::resolved_ts(obs_seq, b.tp).is_none() {
                        continue;
                    }
                    let Some(intervals) = alpha_sats.past_from_to(b.tp + 1, cut.bound_from(b.tp + 1))
                    else {
                        continue;
                    };
                    let Some((new_low, new_up)) = compute_sats(obs_seq, interval, b.tp, intervals) else {
                        continue;
                    };
                    remove.push((index, new_low, new_up));
                }

                let mut extracted = Vec::with_capacity(remove.len());
                let mut hit = 0;
                let mut pos = 0;
                beta.parked.retain(|p| {
                    let matched = hit < remove.len() && remove[hit].0 == pos;
                    if matched {
                        hit += 1;
                        extracted.push(*p);
                    }
                    pos += 1;
                    !matched
                });
                for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted) {
                    let sat = PastSatA {
                        prev_tp: seq.tp,
                        current_tp: seq.tp,
                        lowest_out: new_low,
                        highest_out: new_high,
                        seq: seq.seq,
                    };
                    result.push((tuple.clone(), insert_run::<_, Since>(&mut beta.satisfactions, sat)));
                }

                let mut res = Vec::new();
                loop {
                    let mut updates = Vec::new();
                    for (index, b) in beta.satisfactions.iter().enumerate() {
                        let lower = max(b.current_tp, b.highest_out);
                        if lower >= cut.scan_end() {
                            break;
                        }
                        let Some(intervals) = alpha_sats.past_from_to(lower + 1, cut.bound_from(lower + 1))
                        else {
                            continue;
                        };
                        let Some((new_low, new_high)) =
                            time_update_neg(b.prev_tp, b.current_tp, intervals, interval, obs_seq, &compute_sats)
                        else {
                            continue;
                        };
                        updates.push(Pending::both(index, new_low, new_high));
                    }

                    let folded = fold_extend::<_, NotSince>(&mut beta.satisfactions, &updates);
                    res.extend(folded.emitted);
                    if !folded.skipped {
                        break;
                    }
                }
                if !res.is_empty() {
                    result.push((tuple.clone(), res));
                }
            }
            result
        }

        pub fn compute_sats(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
            intervals: AntiIntervals,
        ) -> Option<(usize, usize)> {
            let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
            let tmp_res = match obs_seq.associated_interval_ts_exact(
                up_ts + interval.get_start(),
                low_ts + interval.get_raw_end(),
                Past,
            ) {
                InfinityIntervalsReturn::Literal(b) => Some((b, b)),
                InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
                _ => None,
            };

            let (new_low, new_high) = tmp_res?;
            match intervals {
                AntiIntervals::Literal(low) => {
                    if new_low == low || low == new_high || (low >= new_low && low <= new_high) {
                        Some((low, low))
                    } else {
                        None
                    }
                }
                AntiIntervals::Interval(low, up) => {
                    if new_low > up {
                        None
                    } else {
                        Some((
                            if new_low >= low { new_low } else { low },
                            if new_high > up { up } else { new_high },
                        ))
                    }
                }
                _ => None,
            }
        }

        pub fn clean_up_a_b(
            beta_alpha: &mut Key<AntiPartialSequence, PastSatsA>,
            frontier_tp: usize,
            obs_seq: &mut ObservationSequence,
            window: bool,
        ) -> CleanUp {
            fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
                if let InfinityIntervals::Literal(_, ts) = ii {
                    Some(ts)
                } else {
                    None
                }
            }
            // A beta at a time point without a timestamp is judged by the
            // greatest one it can have, as the operator's clean-up has judged
            // it since it stopped reading a timestamp such a time point lacks
            // (which aborted the worker here).
            fn greatest_ts(ii: InfinityIntervals) -> Option<usize> {
                match ii {
                    InfinityIntervals::Literal(_, ts) | InfinityIntervals::Interval(_, _, _, ts) => Some(ts),
                    InfinityIntervals::InfInterval(..) => None,
                }
            }

            let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
            let has_gap = has_gap_opt.is_some();

            let frontier_ts_opt = _extract_ts(obs_seq.interval_at(frontier_tp));

            if frontier_ts_opt.is_none() {
                return Keep;
            }

            let frontier_ts = frontier_ts_opt.unwrap();

            beta_alpha.subscribers.retain(|_, subs| {
                drain_expired_sats_prefix(
                    &mut subs.satisfactions,
                    &mut subs.min_tp,
                    |sub| {
                        if has_gap && sub.highest_out < has_gap_opt.unwrap() {
                            true
                        } else if sub.current_tp < frontier_tp {
                            match greatest_ts(obs_seq.interval_at_capped(sub.current_tp, frontier_tp)) {
                                Some(beta_ts) => beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts,
                                None => false,
                            }
                        } else {
                            false
                        }
                    },
                    |fs| fs.prev_tp,
                );
                let parked_before = subs.parked.len();
                subs.parked.retain(|p| {
                    if p.tp >= frontier_tp {
                        return true;
                    }
                    match greatest_ts(obs_seq.interval_at_capped(p.tp, frontier_tp)) {
                        Some(p_ts) => p_ts + beta_alpha.interval.get_raw_end() >= frontier_ts,
                        None => true,
                    }
                });
                if subs.parked.len() != parked_before {
                    subs.min_tp = subs.exact_min_tp();
                }
                if let Some(p) = subs.parked.first() {
                    subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                }
                !subs.satisfactions.is_empty() || !subs.parked.is_empty()
            });
            let verdict = if beta_alpha.subscribers.is_empty() {
                CleanUp::CleanUp
            } else {
                Keep
            };

            let min_tps = beta_alpha
                .subscribers
                .values()
                .flat_map(|subs| {
                    subs.satisfactions
                        .first()
                        .map(|s| s.prev_tp)
                        .into_iter()
                        .chain(subs.parked.iter().map(|p| p.tp.min(p.seq)).min())
                })
                .min()
                .unwrap_or(usize::MAX);

            combined_verdict(
                verdict,
                alpha_clean_up(&mut beta_alpha.satisfactions, min_tps, frontier_tp, window),
            )
        }
    }

    pub mod neg_since_inf {
        //! NOT SINCE [a,*) (`past_neg_since/variant_a_inf.rs`).

        use super::*;
        use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
        use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::alpha_clean_up;
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
        use crate::operators::data_structures::types::{combined_verdict, CleanUp};
        use crate::operators::data_structures::types::CleanUp::Keep;

        pub fn compute_sats(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
            intervals: AntiIntervals,
        ) -> Option<(usize, usize)> {
            let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
            let tmp_res = match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
                InfinityIntervalsReturn::Literal(b) => Some(b),
                InfinityIntervalsReturn::Interval(a, _) => Some(a),
                _ => None,
            };

            let new_low = tmp_res?;
            match intervals {
                AntiIntervals::Literal(low) => {
                    if low >= new_low {
                        Some((low, low))
                    } else {
                        None
                    }
                }
                AntiIntervals::Interval(low, up) => {
                    if new_low > up {
                        None
                    } else {
                        Some((if new_low >= low { new_low } else { low }, up))
                    }
                }
                _ => None,
            }
        }

        pub fn parked_owes(
            alpha: &mut AntiPartialSequence,
            obs_seq: &mut ObservationSequence,
            a: usize,
            parked: &PastSeqA,
            frontier_tp: usize,
        ) -> bool {
            if parked.tp >= frontier_tp {
                return true;
            }
            let reach = match alpha.past_from_to(parked.tp + 1, frontier_tp + 1) {
                None => parked.tp,
                Some(AntiIntervals::Literal(end)) | Some(AntiIntervals::Interval(_, end)) => end,
                Some(AntiIntervals::InfInterval(_)) => return true,
            };
            if reach >= frontier_tp {
                return true;
            }
            match (
                obs_seq.new_associated_interval_tp(parked.tp),
                obs_seq.new_associated_interval_tp(reach),
            ) {
                (Some((beta_ts, _)), Some((_, reach_ts))) => reach_ts >= beta_ts.saturating_add(a),
                _ => true,
            }
        }

        pub fn clean_up_a_inf(
            beta_alpha: &mut Key<AntiPartialSequence, PastSatsA>,
            frontier_tp: usize,
            obs_seq: &mut ObservationSequence,
            window: bool,
        ) -> CleanUp {
            let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
                let alpha = &mut beta_alpha.satisfactions;
                let a = beta_alpha.interval.get_start();
                beta_alpha.subscribers.retain(|_, subs| {
                    drain_expired_sats_prefix(
                        &mut subs.satisfactions,
                        &mut subs.min_tp,
                        |sub| sub.current_tp < frontier_tp && sub.highest_out < frontier_tp,
                        |fs| fs.prev_tp,
                    );
                    let parked_before = subs.parked.len();
                    subs.parked.retain(|parked| parked_owes(alpha, obs_seq, a, parked, frontier_tp));
                    if subs.parked.len() != parked_before {
                        subs.min_tp = subs.exact_min_tp();
                    }
                    if let Some(p) = subs.parked.first() {
                        subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                    }
                    !subs.satisfactions.is_empty() || !subs.parked.is_empty()
                });
                if beta_alpha.subscribers.is_empty() {
                    CleanUp::CleanUp
                } else {
                    Keep
                }
            } else {
                Keep
            };

            let min_tps = beta_alpha
                .subscribers
                .values()
                .flat_map(|subs| {
                    subs.satisfactions
                        .first()
                        .map(|s| s.prev_tp)
                        .into_iter()
                        .chain(subs.parked.iter().map(|p| p.tp.min(p.seq)).min())
                })
                .min()
                .unwrap_or(usize::MAX);

            combined_verdict(
                verdict,
                alpha_clean_up(&mut beta_alpha.satisfactions, min_tps, frontier_tp, window),
            )
        }
    }

    pub mod until {
        //! UNTIL [a,b], with the park, the unpark, the end-of-stream flush and
        //! the due visit's walks that every future window starting above 0
        //! shares (`future_shared_functions.rs`, `future_until/variant_a_b.rs`,
        //! `future_until/shared_functionalities.rs`, `future_temporal/until_due.rs`).

        use super::*;
        use crate::operators::data_structures::observation_sequence::TimeMode::Future;
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
        use crate::operators::data_structures::runs::fold::insert_run;
        use crate::operators::data_structures::runs::rules::Until;
        use crate::operators::data_structures::types::{combined_verdict, CleanUp};
        use crate::operators::data_structures::types::CleanUp::Keep;
        use crate::types::Intervals::{Interval, Literal};
        use std::cmp::{max, min};

        pub fn insert_into_park(sats: &mut FutureSatsA, sat: FutureSeqA) -> Vec<Range<usize>> {
            sats.parked.insert(insertion_point(&sats.parked, sat.tp), sat);
            vec![]
        }

        pub fn generic_unpark_sats<F>(
            sats: &mut FutureSatsA,
            span: Range<usize>,
            new_interval: Intervals,
            interval: TimeInterval,
            obs_seq: &mut ObservationSequence,
            compute_sat: F,
        ) -> Vec<FutureSatA>
        where
            F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
        {
            let (lower, upper) = new_interval.flatten();
            let mut to_remove: Vec<usize> = Vec::new();
            let mut new_sats = Vec::new();

            for index in span {
                let Some(sat) = sats.parked.get_mut(index) else {
                    continue;
                };

                let connect = sat.tp <= upper
                    || sat.tp == upper + 1
                    || upper >= sat.seq
                    || upper + 1 == sat.seq;
                let relevant = lower <= sat.seq || sat.tp < upper;
                if !(relevant && connect) { continue; }

                sat.seq = min(sat.tp, lower);
                let Some((new_low, new_up)) = compute_sat(obs_seq, interval, sat.tp) else {
                    continue;
                };
                let adj_new_low = max(new_low, sat.seq);
                let adj_new_up = min(new_up, sat.tp);
                let to_high = adj_new_low > new_up || adj_new_up > new_up;
                let to_low = adj_new_low < new_low || adj_new_up < new_low;
                if to_high || to_low {
                    continue;
                }

                new_sats.push(FutureSatA {
                    prev_tp: sat.tp,
                    current_tp: sat.tp,
                    seq: sat.seq,
                    lowest_out: adj_new_low,
                    highest_out: adj_new_up,
                });
                to_remove.push(index);
            }

            let mut hit = 0;
            let mut pos = 0;
            sats.parked.retain(|_| {
                let matched = hit < to_remove.len() && to_remove[hit] == pos;
                if matched {
                    hit += 1;
                }
                pos += 1;
                !matched
            });
            new_sats
        }

        pub fn insert_alpha_compute_sat(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
        ) -> Option<(usize, usize)> {
            let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
            let lower = up_ts.saturating_sub(interval.get_raw_end());
            let upper = low_ts.saturating_sub(interval.get_start());
            let valid = (lower < upper) || (up_ts == low_ts && up_ts >= interval.get_start());
            if !valid {
                return None;
            }
            match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
                InfinityIntervalsReturn::Literal(b) => Some((b, b)),
                InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
                _ => None,
            }
        }

        pub fn clean_up(
            beta_alpha: &mut Key<PartialSequence, FutureSatsA>,
            frontier_tp: usize,
        ) -> CleanUp {
            beta_alpha.subscribers.retain(|_, subs| {
                drain_expired_sats_prefix(
                    &mut subs.satisfactions,
                    &mut subs.min_tp,
                    |beta| beta.current_tp < frontier_tp,
                    |fs| fs.prev_tp,
                );
                subs.parked.retain(|p| p.tp >= frontier_tp);
                if let Some(p) = subs.parked.first() {
                    subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                }
                !subs.satisfactions.is_empty() || !subs.parked.is_empty()
            });

            let verdict = if beta_alpha.subscribers.is_empty() {
                CleanUp::CleanUp
            } else {
                Keep
            };
            if frontier_tp > 0 {
                beta_alpha.satisfactions.clean_up(frontier_tp - 1);
            }
            combined_verdict(
                verdict,
                if beta_alpha.satisfactions.satisfactions.is_empty() {
                    CleanUp::CleanUp
                } else {
                    Keep
                },
            )
        }

        pub fn flush_parked_a_generic<F>(
            satisfactions: &PartialSequence,
            subscribers: &mut HashMap<Valuation, FutureSatsA>,
            interval: TimeInterval,
            obs_seq: &mut ObservationSequence,
            compute_sat: F,
        ) -> Vec<(Valuation, Vec<Range<usize>>)>
        where
            F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
        {
            let mut result = Vec::new();
            for (tuple, subs) in subscribers.iter_mut() {
                if subs.parked.is_empty() {
                    continue;
                }
                let mut kept = Vec::with_capacity(subs.parked.len());
                let mut converted = Vec::new();
                for sat in std::mem::take(&mut subs.parked) {
                    match convert_parked(satisfactions, interval, obs_seq, &compute_sat, sat) {
                        Ok(sat) => converted.push(sat),
                        Err(sat) => kept.push(sat),
                    }
                }
                subs.parked = kept;
                let mut ranges = Vec::new();
                for sat in converted {
                    ranges.append(&mut insert_run::<_, Until>(&mut subs.satisfactions, sat));
                }
                if !ranges.is_empty() {
                    result.push((tuple.clone(), ranges));
                }
            }
            result
        }

        pub fn convert_parked<F>(
            satisfactions: &PartialSequence,
            interval: TimeInterval,
            obs_seq: &mut ObservationSequence,
            compute_sat: &F,
            mut sat: FutureSeqA,
        ) -> Result<FutureSatA, FutureSeqA>
        where
            F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
        {
            if let Interval(seq_low, _) = insert_beta_relevant_sequence(satisfactions, sat.tp) {
                sat.seq = min(sat.seq, seq_low);
            }
            let Some((new_low, new_up)) = compute_sat(obs_seq, interval, sat.tp) else {
                return Err(sat);
            };
            let adj_low = max(new_low, sat.seq);
            let adj_up = min(new_up, sat.tp);
            if adj_low > new_up || adj_up < new_low || adj_low > adj_up {
                return Err(sat);
            }
            Ok(FutureSatA {
                prev_tp: sat.tp,
                current_tp: sat.tp,
                seq: sat.seq,
                lowest_out: adj_low,
                highest_out: adj_up,
            })
        }

        pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
            match beta_alpha.get_seq_prefix(tp) {
                None => Literal(tp),
                Some(intervals) => match intervals {
                    Literal(a) => {
                        if a == tp {
                            Literal(tp)
                        } else {
                            if a + 1 == tp {
                                Interval(a, tp)
                            } else {
                                Literal(tp)
                            }
                        }
                    }
                    Interval(a, b) => {
                        if tp == b || (b + 1) == tp {
                            Interval(a, tp)
                        } else {
                            Literal(tp)
                        }
                    }
                },
            }
        }

        pub fn resolve_parked_a_generic<F>(
            satisfactions: &PartialSequence,
            subscribers: &mut HashMap<Valuation, FutureSatsA>,
            interval: TimeInterval,
            obs_seq: &mut ObservationSequence,
            mut settled: impl FnMut(&PartialSequence, &FutureSeqA, &mut ObservationSequence) -> bool,
            convert: bool,
            compute_sat: F,
        ) -> Vec<(Valuation, Vec<Range<usize>>)>
        where
            F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
        {
            let mut result = Vec::new();
            for (tuple, subs) in subscribers.iter_mut() {
                if subs.parked.is_empty() {
                    continue;
                }
                let before = subs.parked.len();
                let mut kept = Vec::with_capacity(subs.parked.len());
                let mut converted = Vec::new();
                for sat in std::mem::take(&mut subs.parked) {
                    if !settled(satisfactions, &sat, obs_seq) {
                        kept.push(sat);
                    } else if convert {
                        if let Ok(run) = convert_parked(satisfactions, interval, obs_seq, &compute_sat, sat) {
                            converted.push(run);
                        }
                    }
                }
                subs.parked = kept;
                let mut ranges = Vec::new();
                for sat in converted {
                    ranges.append(&mut insert_run::<_, Until>(&mut subs.satisfactions, sat));
                }
                if subs.parked.len() != before {
                    subs.min_tp = subs.exact_min_tp();
                }
                if !ranges.is_empty() {
                    result.push((tuple.clone(), ranges));
                }
            }
            result
        }

        pub fn retain_unsettled_a(
            subscribers: &mut HashMap<Valuation, FutureSatsA>,
            parked: bool,
            mut settled: impl FnMut(usize, usize, usize) -> bool,
        ) {
            subscribers.retain(|_, s| {
                let before = (s.satisfactions.len(), s.parked.len());
                s.satisfactions.retain(|r| !settled(r.seq, r.prev_tp, r.current_tp));
                if parked {
                    s.parked.retain(|p| !settled(p.seq, p.tp, p.tp));
                }
                if (s.satisfactions.len(), s.parked.len()) != before {
                    s.min_tp = s.exact_min_tp();
                }
                !s.satisfactions.is_empty() || !s.parked.is_empty()
            });
        }
    }

    pub mod until_inf {
        //! UNTIL [a,*) (`future_until/variant_a_inf.rs`).

        use super::*;

        pub fn insert_alpha_compute_sat(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
        ) -> Option<(usize, usize)> {
            let (low_ts, _) = obs_seq.new_associated_interval_tp(tp)?;
            if low_ts < interval.get_start() {
                return None;
            }
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
                InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                    Some((0, b))
                }
                _ => None,
            }
        }
    }

    pub mod neg_until {
        //! NOT UNTIL [a,b], with the clean-up that [a,*) shares
        //! (`future_shared_functions.rs`, `future_neg_until/variant_a_b.rs`).

        use super::*;
        use crate::operators::data_structures::observation_sequence::TimeMode::Future;
        use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, time_update_neg};
        use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
        use crate::operators::data_structures::runs::rules::{NotUntil, Until};
        use crate::operators::data_structures::types::CleanUp;
        use crate::progress::settled::SettledCut;
        use std::cmp::min;

        pub fn clean_up_neg_future_dead_below<S>(
            satisfactions: &mut AntiPartialSequence,
            subscribers: &mut HashMap<Vec<Constant>, S>,
            dead_below: usize,
            mut drain: impl FnMut(&mut S, usize) -> bool,
        ) -> bool {
            if dead_below == 0 {
                return false;
            }
            subscribers.retain(|_, subs| drain(subs, dead_below));
            satisfactions.clean_up(dead_below - 1);
            subscribers.is_empty() && satisfactions.holds_no_alpha_above(dead_below - 1)
        }

        pub fn clean_up_neg_future_a(
            satisfactions: &mut AntiPartialSequence,
            subscribers: &mut HashMap<Vec<Constant>, FutureSatsA>,
            frontier_tp: usize,
            dead_below: Option<usize>,
        ) -> CleanUp {
            if let Some(gap_tp) = satisfactions.has_gap(frontier_tp) {
                subscribers.retain(|_, subs| {
                    drain_expired_sats_prefix(
                        &mut subs.satisfactions,
                        &mut subs.min_tp,
                        |beta| beta.current_tp < gap_tp,
                        |fs| fs.prev_tp,
                    );
                    if let Some(p) = subs.parked.first() {
                        subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                    }
                    !subs.satisfactions.is_empty() || !subs.parked.is_empty()
                });

                satisfactions.clean_up(gap_tp);
            }
            let done = dead_below.map_or(false, |dead_below| {
                clean_up_neg_future_dead_below(satisfactions, subscribers, dead_below, |subs, dead_below| {
                    drain_expired_sats_prefix(
                        &mut subs.satisfactions,
                        &mut subs.min_tp,
                        |beta| beta.highest_out < dead_below,
                        |fs| fs.prev_tp,
                    );
                    let parked_before = subs.parked.len();
                    subs.parked.retain(|p| p.tp >= dead_below);
                    if subs.parked.len() != parked_before {
                        subs.min_tp = subs.exact_min_tp();
                    } else if let Some(p) = subs.parked.first() {
                        subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
                    }
                    !subs.satisfactions.is_empty() || !subs.parked.is_empty()
                })
            });
            if done {
                CleanUp::CleanUp
            } else {
                CleanUp::Keep
            }
        }

        pub fn compute_beta(
            betas: &mut Key<AntiPartialSequence, FutureSatsA>,
            cut: &SettledCut,
            obs_seq: &mut ObservationSequence,
        ) -> Vec<(Valuation, Vec<Range<usize>>)> {
            let mut result = Vec::new();
            for (tuple, beta) in betas.subscribers.iter_mut() {
                let mut remove: Vec<(usize, usize, usize)> = Vec::new();
                for (index, b) in beta.parked.iter().enumerate() {
                    if b.tp > cut.scan_end() {
                        break;
                    }
                    let low = cut.settled_down_from(b.tp);
                    if low >= b.tp {
                        continue;
                    }
                    let Some(intervals) = betas.satisfactions.future_from_to(b.tp) else {
                        continue;
                    };
                    if let Some((new_low, new_up)) =
                        compute_sats(obs_seq, betas.interval, b.tp, intervals.clamp_lower(low))
                    {
                        remove.push((index, new_low, new_up))
                    }
                }

                let mut extracted = Vec::with_capacity(remove.len());
                let mut hit = 0;
                let mut pos = 0;
                beta.parked.retain(|p| {
                    let matched = hit < remove.len() && remove[hit].0 == pos;
                    if matched {
                        hit += 1;
                        extracted.push(*p);
                    }
                    pos += 1;
                    !matched
                });
                for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted).rev() {
                    let sat = FutureSatA {
                        prev_tp: seq.tp,
                        current_tp: seq.tp,
                        seq: seq.seq,
                        lowest_out: new_low,
                        highest_out: new_high,
                    };
                    result.push((tuple.clone(), insert_run::<_, Until>(&mut beta.satisfactions, sat)));
                }

                let mut updates = Vec::new();
                for (index, b) in beta.satisfactions.iter().enumerate() {
                    let lower = min(b.prev_tp, b.lowest_out);
                    if lower > cut.scan_end() {
                        break;
                    }
                    let low = cut.settled_down_from(lower);
                    if low >= lower {
                        continue;
                    }
                    let Some(intervals) = betas.satisfactions.future_from_to(lower) else {
                        continue;
                    };
                    if let Some((new_low, new_high)) = time_update_neg(
                        b.prev_tp,
                        b.current_tp,
                        intervals.clamp_lower(low),
                        betas.interval,
                        obs_seq,
                        compute_sats,
                    ) {
                        updates.push(Pending::both(index, new_low, new_high));
                    }
                }

                let res = fold_extend::<_, NotUntil>(&mut beta.satisfactions, &updates).emitted;
                if !res.is_empty() {
                    result.push((tuple.clone(), res));
                }
            }
            result
        }

        pub fn compute_sats(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
            intervals: AntiIntervals,
        ) -> Option<(usize, usize)> {
            let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
            let lower = up_ts.saturating_sub(interval.get_raw_end());
            let upper = low_ts.saturating_sub(interval.get_start());
            let valid = (lower < upper) || (up_ts == low_ts && up_ts >= interval.get_start());
            if !valid {
                return None;
            }

            let tmp_res = match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
                InfinityIntervalsReturn::Literal(b) => Some((b, b)),
                InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
                _ => None,
            };

            let (new_low, new_high) = tmp_res?;
            let (low, up) = match intervals {
                AntiIntervals::Literal(l) => (l, l),
                AntiIntervals::Interval(l, u) => (l, u),
                _ => return None,
            };

            let lower = new_low.max(low);
            let upper = new_high.min(up);

            (lower <= upper).then_some((lower, upper))
        }
    }

    pub mod neg_until_inf {
        //! NOT UNTIL [a,*) (`future_neg_until/variant_a_inf.rs`).

        use super::*;
        use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
        use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::time_update_neg;
        use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
        use crate::operators::data_structures::runs::rules::{NotUntil, Until};
        use crate::progress::settled::SettledCut;

        pub fn compute_beta(
            betas: &mut Key<AntiPartialSequence, FutureSatsA>,
            cut: &SettledCut,
            obs_seq: &mut ObservationSequence,
        ) -> Vec<(Valuation, Vec<Range<usize>>)> {
            let mut result = Vec::new();
            for (tuple, beta) in betas.subscribers.iter_mut() {
                let mut remove: Vec<(usize, usize, usize)> = Vec::new();
                for (index, b) in beta.parked.iter().enumerate() {
                    let low = cut.settled_down_from(b.tp);
                    if low >= b.tp {
                        continue;
                    }
                    if let Some(intervals) = betas.satisfactions.future_from_to(b.tp) {
                        if let Some((new_low, new_up)) =
                            compute_sats(obs_seq, betas.interval, b.tp, intervals.clamp_lower(low))
                        {
                            remove.push((index, new_low, new_up))
                        }
                    }
                }

                let mut extracted = Vec::with_capacity(remove.len());
                let mut hit = 0;
                let mut pos = 0;
                beta.parked.retain(|p| {
                    let matched = hit < remove.len() && remove[hit].0 == pos;
                    if matched {
                        hit += 1;
                        extracted.push(*p);
                    }
                    pos += 1;
                    !matched
                });
                for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted) {
                    let sat = FutureSatA {
                        prev_tp: seq.tp,
                        current_tp: seq.tp,
                        seq: seq.seq,
                        lowest_out: new_low,
                        highest_out: new_high,
                    };

                    result.push((tuple.clone(), insert_run::<_, Until>(&mut beta.satisfactions, sat)));
                }

                let mut updates = Vec::new();
                for (index, b) in beta.satisfactions.iter().enumerate() {
                    let lower = if b.prev_tp < b.lowest_out {
                        b.prev_tp
                    } else {
                        b.lowest_out
                    };
                    if lower > cut.scan_end() {
                        break;
                    }
                    let low = cut.settled_down_from(lower);
                    if low < lower {
                        if let Some(intervals) = betas.satisfactions.future_from_to(lower) {
                            if let Some((new_low, new_high)) = time_update_neg(
                                b.prev_tp,
                                b.current_tp,
                                intervals.clamp_lower(low),
                                betas.interval,
                                obs_seq,
                                compute_sats,
                            ) {
                                updates.push(Pending::both(index, new_low, new_high));
                            }
                        }
                    }
                }

                let res = fold_extend::<_, NotUntil>(&mut beta.satisfactions, &updates).emitted;
                if !res.is_empty() {
                    result.push((tuple.clone(), res));
                }
            }
            result
        }

        pub fn compute_sats(
            obs_seq: &mut ObservationSequence,
            interval: TimeInterval,
            tp: usize,
            intervals: AntiIntervals,
        ) -> Option<(usize, usize)> {
            let tmp_res = match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    if beta_ts >= interval.get_start() {
                        match obs_seq.associated_upper_bound_ts(beta_ts - interval.get_start()) {
                            InfinityIntervalsReturn::Literal(b)
                            | InfinityIntervalsReturn::Interval(_, b) => Some((0, b)),
                            _ => None,
                        }
                    } else {
                        None
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
                    if low_ts >= interval.get_start() {
                        match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
                            InfinityIntervalsReturn::Literal(b)
                            | InfinityIntervalsReturn::Interval(_, b) => Some((0, b)),
                            _ => None,
                        }
                    } else {
                        None
                    }
                }
                _ => None,
            };

            if let Some((new_low, new_high)) = tmp_res {
                match intervals {
                    AntiIntervals::Literal(low) => {
                        if new_low == low || low == new_high || (low >= new_low && low <= new_high) {
                            Some((low, low))
                        } else {
                            None
                        }
                    }
                    AntiIntervals::Interval(low, up) => {
                        if new_low > up {
                            None
                        } else {
                            let lower = if new_low >= low { new_low } else { low };
                            let upper = if new_high > up { up } else { new_high };
                            (lower <= upper).then_some((lower, upper))
                        }
                    }
                    _ => None,
                }
            } else {
                None
            }
        }
    }
}
