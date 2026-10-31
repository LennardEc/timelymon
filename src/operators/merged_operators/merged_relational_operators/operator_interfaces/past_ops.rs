use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::asked_betas::AskedBetas;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, BetaSatisfaction0, BetaSatisfaction0Inf, BetaSatisfactionA,
    BetaSatisfactionAInf, OverlapFreeSequencesPast,
};
use crate::operators::data_structures::overlap_free_sequences::types::{
    PastSat0, PastSatA, PastSatAInf,
};
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_satisfaction_sequence_alpha, init_anti_satisfaction_sequence_beta,
    AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta,
};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::types::{combined_verdict, CleanUp};
use crate::operators::merged_operators::merged_relational_operators::shared_functions::temporal_inner_join;
use crate::operators::merged_operators::types::{
    StateCleaner, TemporalAntiJoinAlpha, TemporalAntiJoinBeta, TemporalSatisfactionSequence,
};
use crate::timeunits::TimeInterval;
use crate::types::{get_first_and_last, Intervals, TransmissionRange};
use std::ops::Range;

pub fn init_once_merged_connectives(
    interval: TimeInterval,
) -> Box<dyn TemporalSatisfactionSequence> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_start() == 0;

    if !based_0 && !is_infinite {
        Box::new(BetaSatisfactionA::new(interval))
    } else {
        if is_infinite {
            if based_0 {
                Box::new(BetaSatisfaction0Inf {
                    lowest: 0,
                    highest: 0,
                    initialized: false,
                    max_tp: None,
                })
            } else {
                Box::new(BetaSatisfactionAInf {
                    satisfactions: PastSatAInf::new((0, 0, 0, false)),
                    initialized: false,
                    min_tp: None,
                    max_tp: None,
                    interval,
                    waits: None,
                })
            }
        } else {
            Box::new(BetaSatisfaction0 {
                satisfactions: Vec::new(),
                min_tp: None,
                max_tp: None,
                interval,
            })
        }
    }
}

/// ONCE[0,*) side of the merged JOIN, read by probes.
///
/// ONCE[0,*) holds at every time point from the earliest beta of the key on
/// and reads no timestamp. That is what the key of an asked ONCE over [0,*)
/// keeps (`AskedBetas`), and this side keeps one such key: `holds_from` is
/// where ONCE starts to hold, and no time message moves it, so the key is
/// never swept (the eager [0,*) key keeps a highest time point that a sweep
/// over every key moves at every time message).
///  - `join_wrapper` intersects a probe with [holds_from, inf): probes carry
///    time points the co-side stored, so nothing above needs to be kept;
///  - `insert_into` emits only what the insert added to that set. The first
///    beta adds [first, inf), which the join only intersects with the
///    co-side's stored time points and never emits as it is; an earlier beta
///    later adds [new, old) below the old start; any other beta adds nothing;
///  - `update_time` emits nothing (the merged join does not sweep this side,
///    and its end-of-input flush finds nothing to convert).
///
/// Each pair (co-side time point i, this key) is found exactly once, by the
/// later of two events: i stored on the co-side (its probe meets
/// [holds_from, inf)), or this side's set growing to take in i (the first
/// beta, or an earlier one). The earlier event misses it: before the first
/// beta the probe meets nothing, and before i is stored nothing probes it.
/// Neither event comes later than the eager sweep would have found the pair.
///
/// Not used when the co-side is itself ONCE[0,*) (two such sides would
/// intersect two unbounded sets), nor by union or anti-join, which emit what
/// `update_time` and `insert_into` return as verdicts; see
/// is_lazy_once_0inf_join_side in merged_operators::shared_functions.
pub struct BetaSatisfaction0InfLazyJoin {
    betas: AskedBetas,
    max_tp: Option<usize>,
}

pub fn init_once_0inf_lazy_join(
    interval: TimeInterval,
) -> Box<dyn TemporalSatisfactionSequence> {
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    assert!(
        interval.is_infinite() && interval.get_start() == 0,
        "the probed ONCE side holds for a [0,*) window only, not {interval:?}"
    );
    Box::new(BetaSatisfaction0InfLazyJoin {
        betas: AskedBetas::new(interval),
        max_tp: None,
    })
}

impl TemporalSatisfactionSequence for BetaSatisfaction0InfLazyJoin {
    fn update_time(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        // A timestamp never changes where ONCE[0,*) holds.
        vec![]
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        let before = self.betas.holds_from();
        self.betas.insert_betas(&ranges, obs_seq);
        match (before, self.betas.holds_from()) {
            // The first beta: everything from it on, for the probe only.
            (None, Some(first)) => vec![TransmissionRange::from(Run::new(first, usize::MAX))],
            // An earlier beta: only the time points below the old start;
            // those from it on were in the first wave already.
            (Some(old), Some(first)) if first < old => {
                vec![TransmissionRange::from(Run::new(first, old - 1))]
            }
            _ => vec![],
        }
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // Without a beta ONCE holds nowhere, not at time point 0.
        let Some(first) = self.betas.holds_from() else {
            return vec![];
        };
        let mut casted_data = vec![Intervals::Interval(first, usize::MAX)];
        temporal_inner_join(&mut casted_data, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        // Bookkeeping for the state cleaner only; where ONCE holds is read
        // off the earliest beta.
        self.max_tp = Some(self.max_tp.map_or(max_tp, |m| m.max(max_tp)));
    }

    /// An unbounded window keeps its beta (`AskedBetas::clean_below`).
    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        _state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.betas.clean_below(frontier_tp, obs_seq)
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        match self.betas.holds_from() {
            Some(first) => (first, self.max_tp.unwrap_or(first), 1),
            None => (0, 0, 1),
        }
    }
}

#[cfg(test)]
mod lazy_once_0inf_join_tests {
    use super::*;
    use crate::operators::data_structures::observation_sequence::TimeSeq;
    use crate::timeunits::TS;

    fn obs() -> ObservationSequence {
        let mut o = ObservationSequence::init();
        for i in 0..=20 {
            o.insert(i, i);
        }
        o
    }

    #[test]
    fn uninitialized_lazy_entry_probes_empty_and_update_time_is_noop() {
        let mut seq = init_once_0inf_lazy_join(TimeInterval::new(0, TS::INFINITY));
        assert!(seq
            .join_wrapper(&vec![TransmissionRange::Multiple(0, 5)])
            .is_empty());
        assert!(seq.update_time(&mut obs(), 0..10).is_empty());
    }

    #[test]
    fn init_wave_then_downward_only_no_upward_deltas() {
        let mut o = obs();
        let mut seq = init_once_0inf_lazy_join(TimeInterval::new(0, TS::INFINITY));
        // first beta at 5: one init wave [5, inf)
        let w = seq.insert_into(vec![TransmissionRange::Single(5)], &mut o);
        assert_eq!(w.len(), 1);
        assert_eq!((w[0].start(), w[0].end()), (5, usize::MAX));
        // later beta above lowest: coverage unchanged, NO upward delta
        assert!(seq
            .insert_into(vec![TransmissionRange::Single(9)], &mut o)
            .is_empty());
        // earlier beta at 2: exactly the gap [2, 4]
        let d = seq.insert_into(vec![TransmissionRange::Single(2)], &mut o);
        assert_eq!(d.len(), 1);
        assert_eq!((d[0].start(), d[0].end()), (2, 4));
    }

    #[test]
    fn lazy_probe_answers_above_any_insert_time_knowledge() {
        let mut o = obs();
        let mut seq = init_once_0inf_lazy_join(TimeInterval::new(0, TS::INFINITY));
        let _ = seq.insert_into(vec![TransmissionRange::Single(3)], &mut o);
        // co-side position far above any swept/stored highest must hit
        assert!(!seq
            .join_wrapper(&vec![TransmissionRange::Single(1000)])
            .is_empty());
        // and positions below lowest must not
        assert!(seq
            .join_wrapper(&vec![TransmissionRange::Multiple(0, 2)])
            .is_empty());
    }

    /// Over random inserts of beta ranges, in any order: the waves never
    /// overlap and together cover exactly [earliest beta, inf), so the join
    /// finds each pair once; a probe at i meets the side iff some beta lies
    /// at or below i; and the clean-up keeps the key.
    #[test]
    fn the_waves_cover_each_time_point_once() {
        let seeds = crate::operators::test_infrastructure::test_seeds!();
        let mut x = seeds.base() | 1;
        let mut rng = move |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        };
        let mut o = obs();
        let mut cleaner = StateCleaner::RelationalCleaner(RelationalStateCleaner::init(0.5, 0.1));
        for _ in 0..500 {
            let mut seq = init_once_0inf_lazy_join(TimeInterval::new(0, TS::INFINITY));
            let mut earliest = usize::MAX;
            let mut waves = Vec::new();
            for _ in 0..1 + rng(6) {
                let ranges: Vec<_> = (0..1 + rng(3))
                    .map(|_| {
                        let lo = rng(20);
                        let hi = (lo + rng(3)).min(20);
                        earliest = earliest.min(lo);
                        TransmissionRange::from(Run::new(lo, hi))
                    })
                    .collect();
                waves.extend(seq.insert_into(ranges, &mut o).iter().map(|w| (w.start(), w.end())));
                for i in 0..=25 {
                    let met = !seq.join_wrapper(&vec![TransmissionRange::Single(i)]).is_empty();
                    assert_eq!(met, earliest <= i, "probe at {i}, earliest beta {earliest}");
                }
                assert!(seq.update_time(&mut o, 0..20).is_empty());
                assert!(seq.cleaning_up(20, &mut o, &mut cleaner) == CleanUp::Keep);
            }
            waves.sort();
            assert_eq!(waves.first().map(|w| w.0), Some(earliest), "{waves:?}");
            assert_eq!(waves.last().map(|w| w.1), Some(usize::MAX), "{waves:?}");
            assert!(waves.windows(2).all(|p| p[0].1 + 1 == p[1].0), "overlap or gap: {waves:?}");
        }
    }
}

impl TemporalSatisfactionSequence for BetaSatisfaction0 {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_betas(&ranges, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<PastSat0>) -> Vec<Intervals> {
            input
                .into_iter()
                .map(|x| {
                    if x.lowest != x.highest {
                        Intervals::Interval(x.lowest, x.highest)
                    } else {
                        Intervals::Literal(x.lowest)
                    }
                })
                .collect()
        }

        temporal_inner_join(&mut inner_cast(&self.satisfactions), ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfaction0Inf {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_beta(get_first_and_last(&ranges).0, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // Only a stored beta answers a probe: `initialized` says one is stored.
        // A key without one keeps the placeholder (0, 0), which would read as
        // a satisfaction at time point 0. A [0,*) window starts at the beta
        // itself and needs no timestamp, so a stored beta is enough.
        let mut casted_data = if self.initialized {
            vec![if self.lowest != self.highest {
                Intervals::Interval(self.lowest, self.highest)
            } else {
                Intervals::Literal(self.lowest)
            }]
        } else {
            vec![]
        };
        temporal_inner_join(&mut casted_data, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfactionA {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_betas(&ranges, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<PastSatA>) -> Vec<Intervals> {
            input
                .into_iter()
                .map(|x| {
                    if x.lowest != x.highest {
                        Intervals::Interval(x.lowest, x.highest)
                    } else {
                        Intervals::Literal(x.lowest)
                    }
                })
                .collect()
        }

        temporal_inner_join(&mut inner_cast(&self.satisfactions), ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfactionAInf {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_betas(&ranges, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // Only a placed window answers a probe: `initialized` says a beta is
        // stored, `satisfactions.init` that its window is placed. A beta whose
        // window still waits for a timestamp keeps the placeholder (0, 0),
        // which would read as a satisfaction at time point 0.
        let mut casted_data = if self.initialized && self.satisfactions.init {
            vec![if self.satisfactions.lowest != self.satisfactions.highest {
                Intervals::Interval(self.satisfactions.lowest, self.satisfactions.highest)
            } else {
                Intervals::Literal(self.satisfactions.lowest)
            }]
        } else {
            vec![]
        };
        temporal_inner_join(&mut casted_data, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

pub struct PastAntiJoinAlpha {
    temporal_logic: Box<dyn OverlapFreeSequencesPast>,
    anti_join_alpha_logic: Box<dyn AntiSatisfactionSequenceAlpha>,
}

pub fn init_past_anti_join_alpha(interval: TimeInterval) -> Box<dyn TemporalAntiJoinAlpha> {
    Box::new(PastAntiJoinAlpha {
        temporal_logic: init_overlap_free_past_once(interval),
        anti_join_alpha_logic: init_anti_satisfaction_sequence_alpha(),
    })
}

impl TemporalAntiJoinAlpha for PastAntiJoinAlpha {
    fn update_time_lhs(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        self.anti_join_alpha_logic.insert_alpha(
            ranges_to_transmission_range(self.temporal_logic.update(obs_seq, relevant_tp)),
            beta_frontier,
        )
    }

    fn insert_into_lhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        let vals = ranges_to_transmission_range(self.temporal_logic.insert_betas(&ranges, obs_seq));

        self.anti_join_alpha_logic.insert_alpha(vals, beta_frontier)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.temporal_logic.set_max_tp(max_tp)
    }

    fn unpark_stashed_lhs(
        self: &mut Self,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        self.anti_join_alpha_logic
            .unpark_stashed_alphas(beta_frontier)
    }

    fn clean_up_to_lhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp {
        let c0 = self
            .temporal_logic
            .clean_up(inclusive_cut_off, obs_seq, state.get_mut_temporal());
        let c1 = self.anti_join_alpha_logic.clean_up_to(
            inclusive_cut_off,
            &mut RelationalStateCleaner::init(0.0, 0.0),
        );
        combined_verdict(c0, c1)
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.temporal_logic.min_max_len()
    }
}

pub struct PastAntiJoinBeta {
    temporal_logic: Box<dyn OverlapFreeSequencesPast>,
    anti_join_beta_logic: Box<dyn AntiSatisfactionSequenceBeta>,
}

pub fn init_past_anti_join_beta(interval: TimeInterval) -> Box<dyn TemporalAntiJoinBeta> {
    Box::new(PastAntiJoinBeta {
        temporal_logic: init_overlap_free_past_once(interval),
        anti_join_beta_logic: init_anti_satisfaction_sequence_beta(),
    })
}

impl TemporalAntiJoinBeta for PastAntiJoinBeta {
    fn update_time_rhs(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        let _ = self
            .anti_join_beta_logic
            .insert_beta(ranges_to_transmission_range(
                self.temporal_logic.update(obs_seq, relevant_tp),
            ));
        vec![]
    }

    fn insert_beta_rhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        let vals = ranges_to_transmission_range(self.temporal_logic.insert_betas(&ranges, obs_seq));

        let _ = self.anti_join_beta_logic.insert_beta(vals);
        vec![]
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.temporal_logic.set_max_tp(max_tp);
    }

    fn anti_join_wrapper(
        self: &mut Self,
        alphas: Vec<TransmissionRange>,
    ) -> Vec<TransmissionRange> {
        self.anti_join_beta_logic.anti_join(alphas)
    }

    fn clean_up_to_rhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp {
        let c0 = self
            .temporal_logic
            .clean_up(inclusive_cut_off, obs_seq, state.get_mut_temporal());
        let c1 = self.anti_join_beta_logic.clean_up_to(
            inclusive_cut_off,
            &mut RelationalStateCleaner::init(0.0, 0.0),
        );
        combined_verdict(c0, c1)
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.temporal_logic.min_max_len()
    }
}

#[cfg(test)]
mod merged_past_join_wrapper_tests {
    use super::*;
    use crate::timeunits::TS;

    // Regression: a stash entry created before any satisfaction completed has
    // min_tp/max_tp == None; the cross-probe (join_wrapper) previously
    // panicked on unwrap() — reachable in the eq-attrs merged join whenever a
    // key exists with only parked/unresolved state (delay-mode delivery).
    #[test]
    fn fresh_once_0_b_entry_probes_empty_without_panic() {
        let mut seq = init_once_merged_connectives(TimeInterval::new(0, TS::FINITE(3)));
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 5)]);
        assert!(res.is_empty());
    }

    // Regression: ONCE[0,*) entries with no beta yet read as a phantom
    // satisfaction at tp 0 (Literal(0)) — a false-positive join verdict — and
    // panicked on max_tp.unwrap().
    #[test]
    fn uninitialized_once_0_inf_entry_probes_empty() {
        let mut seq = init_once_merged_connectives(TimeInterval::new(0, TS::INFINITY));
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 5)]);
        assert!(res.is_empty());
    }

    // Same phantom for ONCE[a,*).
    #[test]
    fn uninitialized_once_a_inf_entry_probes_empty() {
        let mut seq = init_once_merged_connectives(TimeInterval::new(2, TS::INFINITY));
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 5)]);
        assert!(res.is_empty());
    }

    // A stored ONCE[a,*) beta whose window is not placed yet satisfies no
    // time point: beta at 5 with no timestamp at or after 5 must not match a
    // probe at 0. Once the timestamps arrive, the window opens at the first
    // time point whose timestamp is at least 2 above the beta's, here 7.
    #[test]
    fn once_a_inf_beta_without_placed_window_probes_empty() {
        use crate::operators::data_structures::observation_sequence::TimeSeq;

        let mut obs = ObservationSequence::init();
        for i in 0..=4 {
            obs.insert(i, i);
        }
        let mut seq = init_once_merged_connectives(TimeInterval::new(2, TS::INFINITY));
        seq.setting_max_tp(5);
        let placed = seq.insert_into(vec![TransmissionRange::Multiple(5, 5)], &mut obs);
        assert!(placed.is_empty(), "the window of beta 5 has no timestamp yet, got {:?}", placed);
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 0)]);
        assert!(res.is_empty(), "beta 5 cannot satisfy time point 0, got {:?}", res);

        for i in 5..=8 {
            obs.insert(i, i);
        }
        let placed = seq.update_time(&mut obs, 0..9);
        assert!(!placed.is_empty(), "the window of beta 5 is placed now");
        assert!(seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 6)]).is_empty());
        assert!(!seq.join_wrapper(&vec![TransmissionRange::Multiple(7, 7)]).is_empty());
    }

    // The window of a ONCE[a,*) beta placed by a later timestamp answers
    // every probe inside it, also after a later beta: the timestamps of
    // 0..=5 place the window of beta 0 from 2 on, then beta 9 arrives without
    // a timestamp. A co-side tuple at 3 must match.
    #[test]
    fn once_a_inf_window_placed_by_a_timestamp_answers_probes_after_a_later_beta() {
        use crate::operators::data_structures::observation_sequence::TimeSeq;

        let mut obs = ObservationSequence::init();
        let mut seq = init_once_merged_connectives(TimeInterval::new(2, TS::INFINITY));
        seq.setting_max_tp(0);
        assert!(seq.insert_into(vec![TransmissionRange::Multiple(0, 0)], &mut obs).is_empty());
        for i in 0..=5 {
            obs.insert(i, i);
        }
        let placed = seq.update_time(&mut obs, 0..6);
        assert!(!placed.is_empty(), "the timestamps of 0..=5 place the window of beta 0");
        seq.setting_max_tp(9);
        let _ = seq.insert_into(vec![TransmissionRange::Multiple(9, 9)], &mut obs);
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(3, 3)]);
        assert!(!res.is_empty(), "the window of beta 0 covers 3, got {:?}", res);
    }

    // Regression for the delay-mode missing-verdict bug (tp 118 / key (7,8)
    // on t11_rand): after clean_up drains a dead prefix entry, min_tp becomes
    // the first surviving entry's BETA tp — which interval merges advance to
    // the newest merged beta — so it can exceed the entry's lowest covered
    // position; join_wrapper must still find positions the stored interval
    // covers.
    #[test]
    fn once_0_b_probe_survives_beta_tp_watermark_after_clean_up() {
        use crate::operators::data_structures::observation_sequence::TimeSeq;
        use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
        use crate::operators::merged_operators::shared_functions::operator_typ_to_state_cleaner;
        use crate::types::default_options;

        let interval = TimeInterval::new(0, TS::FINITE(7));
        let mut obs = ObservationSequence::init();
        for i in 0..=20 {
            obs.insert(i, i);
        }
        let mut seq = init_once_merged_connectives(interval);
        // dead prefix entry: beta@0 covers [0,7]
        let _ = seq.insert_into(vec![TransmissionRange::Multiple(0, 0)], &mut obs);
        // separate entry: beta@10 covers [10,17]; beta@12 merges into it
        // ([12,19]) and advances the entry's beta tp to 12 (lowest stays 10)
        let _ = seq.insert_into(vec![TransmissionRange::Multiple(10, 10)], &mut obs);
        let _ = seq.insert_into(vec![TransmissionRange::Multiple(12, 12)], &mut obs);
        // frontier 11: beta@0 is dead (0 + 7 < 11) and drained; the merged
        // entry survives and min_tp becomes its beta tp (12) > its lowest (10)
        let mut cleaner =
            operator_typ_to_state_cleaner(OperatorTyp::PastOp(interval), default_options());
        let verdict = seq.cleaning_up(11, &mut obs, &mut cleaner);
        assert_eq!(verdict, CleanUp::Keep);
        // a late-arriving co-side tuple at tp 11 probes a position the stored
        // interval [10,19] still covers; it must match
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(11, 11)]);
        assert!(
            !res.is_empty(),
            "probe at tp 11 must hit the stored interval [10,19], got {:?}",
            res
        );
    }
}
