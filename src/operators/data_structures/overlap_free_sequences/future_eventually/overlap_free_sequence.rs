use crate::operators::data_structures::runs::parked::{Parked, Probe, SettledRuns};
use crate::operators::data_structures::runs::range_insert::{alike_run_by_run, insert_ranges, PerPoint, RangeInsert};
use crate::operators::data_structures::runs::record::{check_runs, CheckedRuns, Stretch};
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{
    CleanUpReport, NoReport, TemporalStateCleanerSpecial,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{
    band_edge, band_rejects,
};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_b::update_variant_0_b;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_inf::insert_variant_0_inf;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_b::{
    alike_probes, probe, update_variant_a_b,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_inf::{
    complete_a_inf,
    insert_variant_a_inf, update_variant_a_inf,
};
use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general::{
    clean_up, next_general_insert, next_general_update,
};
use crate::operators::data_structures::overlap_free_sequences::neighbour_position::NeighbourInsert;
use crate::operators::data_structures::overlap_free_sequences::types::{
    FutureSat0, FutureSatA, FutureSatAInf, NextSat,
};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::{
    impl_multi_temporal_delegate, new_min_tp_0, new_min_tp_a,
};
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::operators::data_structures::types::CleanUp;
use crate::state::agenda::{unbanded, AgendaSlot, Banded, UNBANDED_SLOT};
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange};
use std::ops::Range;

/// A key of EVENTUALLY and NEXT. Its slot and band (`Banded`) steer the
/// agendas of eventually_finite and eventually_agg: `band_reject(lo, hi)` is
/// the fast reject of the structure's own `update` over `lo..hi` (the prefix
/// of `run_band`), which leaves the parked betas parked too.
pub trait OverlapFreeSequencesFuture: Banded {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>>;
    /// The betas of `ranges`, inserted as `insert_beta` takes them, one by
    /// one, ranges in order (`insert_ranges`).
    fn insert_betas(&mut self, ranges: &[TransmissionRange], obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_ranges(&mut PerPoint(|tp, obs: &mut ObservationSequence| self.insert_beta(tp, obs)), ranges, obs_seq)
    }
    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>>;
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp;
    /// The clean-up rule of `clean_up` without the statistics.
    fn clean_below(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> CleanUp;
    /// Bounded windows: the position whose timestamp decides when the stored
    /// beta that goes first is dead; the rule drops it once the cut (the
    /// frontier minus the window) passes it. `None` when nothing is stored or
    /// nothing expires with time.
    fn next_death_tp(&self) -> Option<usize> {
        None
    }
    /// Bounded windows: the earliest beta of the run the rule cuts first. A
    /// time point dated at least its timestamp minus b can still join the
    /// run, so it bounds how far down the run is read (see
    /// `eventually_due`). `None` when no run is stored.
    fn first_run_beta(&self) -> Option<usize> {
        None
    }
    /// Bounded windows: the lowest position the run the rule cuts first has
    /// emitted. A run cut back to its last beta keeps the positions its
    /// earlier betas emitted, so it can lie below that beta's reach; a beta
    /// arriving late that covers one of them must find the run (see
    /// `eventually_due`). `None` when no run is stored.
    fn first_run_lowest(&self) -> Option<usize> {
        None
    }
    /// The earliest parked beta: one whose window cannot be placed yet. The
    /// rule never removes it; an update that places it starts a run.
    fn first_parked(&self) -> Option<usize> {
        None
    }
    /// The window's end b for a bounded window, `None` for an unbounded one.
    fn window_end(&self) -> Option<usize> {
        None
    }
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
    /// A window [a,*), a > 0: notes whether the key is complete, which takes
    /// it out of the time path's agenda: no timestamp still to come can give
    /// it another verdict, only a beta later than its latest can. It is once
    /// its latest beta has its timestamp, and the time point after the last
    /// it covers lies past that beta, or has a timestamp more than a before
    /// the beta's (timestamps never decrease, so every later one does too).
    fn note_complete(&mut self, _obs_seq: &mut ObservationSequence) {}
    /// A window [a,*), a > 0: the first time point whose timestamp the key
    /// still reads while it is not complete (`note_complete`): its latest
    /// beta's, and those from the last time point it covers on; a key that
    /// covers nothing yet can read any. A complete key reads none until a
    /// later beta comes.
    fn reads_from(&self) -> usize {
        0
    }
    /// Test, debug and checks builds: the key `key`, left out of the walk as
    /// complete (`note_complete`), emits nothing for the band `band`, as a
    /// copy of it shows.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_complete(&self, _key: &crate::types::Valuation, _band: Range<usize>, _obs_seq: &mut ObservationSequence) {}
}

unbanded!(NextSatisfactionsGeneral, BetaSatisfaction0Inf);

/// Shared constructor body of `init_overlap_free_future_eventually{,_multi}`:
/// the two public fns only differ in the trait object the boxes coerce to.
macro_rules! init_future_eventually_body {
    ($interval:ident) => {{
        if $interval.get_start() != 0 {
            if $interval.is_infinite() {
                Box::new(BetaSatisfactionAInf {
                    satisfactions: FutureSatAInf::new((0, 0, false)),
                    initialized: false,
                    min_tp: None,
                    max_tp: None,
                    interval: $interval,
                    complete: false,
                })
            } else {
                Box::new(BetaSatisfactionA::new($interval))
            }
        } else {
            if $interval.is_infinite() {
                Box::new(BetaSatisfaction0Inf {
                    lowest: 0,
                    highest: 0,
                    init: false,
                    min_tp: None,
                    max_tp: None,
                })
            } else {
                Box::new(BetaSatisfaction0 {
                    satisfactions: Vec::new(),
                    min_tp: None,
                    max_tp: None,
                    interval: $interval,
                })
            }
        }
    }};
}

#[inline]
pub fn init_overlap_free_future_eventually_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    init_future_eventually_body!(interval)
}

pub fn init_overlap_free_future_eventually(
    interval: TimeInterval,
) -> Box<dyn OverlapFreeSequencesFuture> {
    init_future_eventually_body!(interval)
}

pub fn init_overlap_free_future_next_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(NextSatisfactionsGeneral::new(interval))
}

pub fn init_overlap_free_future_next(
    interval: TimeInterval,
) -> Box<dyn OverlapFreeSequencesFuture> {
    Box::new(NextSatisfactionsGeneral::new(interval))
}

/// A NEXT key: a run per placed beta, and the betas whose timestamps are not
/// known well enough yet.
pub struct NextSatisfactionsGeneral {
    pub(crate) satisfactions: Vec<NextSat>,
    pub(crate) parked: Parked,
    pub(crate) interval: TimeInterval,
}

impl NextSatisfactionsGeneral {
    pub fn new(interval: TimeInterval) -> NextSatisfactionsGeneral {
        NextSatisfactionsGeneral { satisfactions: Vec::new(), parked: Parked::new(), interval }
    }
}

impl_multi_temporal_delegate!(NextSatisfactionsGeneral);

impl OverlapFreeSequencesFuture for NextSatisfactionsGeneral {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        next_general_insert(self, tp, self.interval, obs_seq)
    }

    /// An alike run of betas at a time (`RangeInsert for NeighbourInsert`).
    fn insert_betas(&mut self, ranges: &[TransmissionRange], obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_ranges(&mut NeighbourInsert(self), ranges, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        next_general_update(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        clean_up(self, frontier_tp, obs_seq)
    }

    fn clean_below(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> CleanUp {
        clean_up(self, frontier_tp, obs_seq)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {}

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (0, 0, self.satisfactions.len())
    }
}

#[derive(Clone, Debug)]
pub struct BetaSatisfaction0 {
    pub(crate) satisfactions: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0Inf {
    pub(crate) init: bool,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct BetaSatisfactionA {
    pub(crate) satisfactions: Vec<FutureSatA>,
    pub(crate) parked: Parked,
    /// The positions of the runs the clean-up rule took off.
    pub(crate) settled: SettledRuns,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

impl BetaSatisfactionA {
    pub fn new(interval: TimeInterval) -> BetaSatisfactionA {
        BetaSatisfactionA {
            satisfactions: Vec::new(),
            parked: Parked::new(),
            settled: SettledRuns::default(),
            min_tp: None,
            max_tp: None,
            interval,
        }
    }

    /// The beta at `tp` against the timestamps known now (`variant_a_b::probe`).
    pub(crate) fn probe(&self, tp: usize, obs_seq: &mut ObservationSequence) -> Probe<Range<usize>> {
        probe(tp, self.interval, obs_seq)
    }

    /// Drops the parked betas no timestamp still to come can place, probed
    /// an alike run at a time (`variant_a_b::alike_probes`).
    fn drop_dead_parked(&mut self, obs_seq: &mut ObservationSequence) {
        let interval = self.interval;
        self.parked.drop_dead(alike_run_by_run(alike_probes, interval, obs_seq));
    }
}

#[derive(Clone, Debug)]
pub struct BetaSatisfactionAInf {
    pub(crate) satisfactions: FutureSatAInf,
    pub(crate) initialized: bool,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
    /// Out of the agenda: no timestamp still to come gives the key a verdict
    /// (`OverlapFreeSequencesFuture::note_complete`).
    pub(crate) complete: bool,
}

/// A key of EVENTUALLY [a,*) has no band of its own: it is filed at the top
/// slot and visited by every time message, unless it is complete, out of the
/// agenda (`OverlapFreeSequencesFuture::note_complete`).
impl AgendaSlot for BetaSatisfactionAInf {
    fn slot(&self) -> Option<usize> {
        (!self.complete).then_some(UNBANDED_SLOT)
    }
}

impl Banded for BetaSatisfactionAInf {
    fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
        self.complete
    }
}

impl_multi_temporal_delegate!(BetaSatisfaction0);

impl_multi_temporal_delegate!(BetaSatisfaction0Inf);

impl OverlapFreeSequencesFuture for BetaSatisfaction0 {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let out = self.insert_one(tp, obs_seq);
        self.checked(out)
    }

    /// An alike run of betas at a time (`RangeInsert` for a `RecordInsert`).
    fn insert_betas(&mut self, ranges: &[TransmissionRange], obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        let out = insert_ranges(self, ranges, obs_seq);
        self.checked(out)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        let out = update_variant_0_b(self, self.interval, obs_seq, relevant_tp);
        self.checked(out)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        let out = clean_up_0_b(self, frontier_tp, state);
        self.checked(out)
    }

    fn clean_below(&mut self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> CleanUp {
        let out = clean_up_0_b(self, frontier_tp, &mut NoReport);
        self.checked(out)
    }

    fn next_death_tp(&self) -> Option<usize> {
        self.satisfactions.first().map(|beta| beta.highest)
    }

    /// A run's `tp` is its earliest beta; its lowest position follows that
    /// beta's timestamp less b.
    fn first_run_beta(&self) -> Option<usize> {
        self.satisfactions.first().map(|beta| beta.tp)
    }

    fn first_run_lowest(&self) -> Option<usize> {
        self.satisfactions.first().map(|beta| beta.lowest)
    }

    fn window_end(&self) -> Option<usize> {
        Some(self.interval.get_raw_end())
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (
            self.min_tp.unwrap_or(0),
            self.max_tp.unwrap_or(0),
            self.satisfactions.len(),
        )
    }
}

impl AgendaSlot for BetaSatisfaction0 {
    fn slot(&self) -> Option<usize> {
        Some(band_edge(&self.satisfactions, self.min_tp, self.max_tp))
    }
}

impl Banded for BetaSatisfaction0 {
    fn band_reject(&self, lower: usize, upper: usize) -> bool {
        band_rejects(&self.satisfactions, self.min_tp, self.max_tp, lower, upper)
    }
}

impl OverlapFreeSequencesFuture for BetaSatisfaction0Inf {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_0_inf(self, tp)
    }

    /// An alike run of betas at a time (`RangeInsert for BetaSatisfaction0Inf`).
    fn insert_betas(&mut self, ranges: &[TransmissionRange], obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_ranges(self, ranges, obs_seq)
    }

    fn update(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        vec![]
    }

    fn clean_up(
        self: &mut Self,
        _frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        CleanUp::Keep
    }

    fn clean_below(&mut self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> CleanUp {
        CleanUp::Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1)
    }
}

impl_multi_temporal_delegate!(BetaSatisfactionA);

impl_multi_temporal_delegate!(BetaSatisfactionAInf);

impl OverlapFreeSequencesFuture for BetaSatisfactionA {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let out = self.insert_one(tp, obs_seq);
        self.checked(out)
    }

    /// An alike run of betas at a time (`RangeInsert` for a `RecordInsert`).
    fn insert_betas(&mut self, ranges: &[TransmissionRange], obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        let out = insert_ranges(self, ranges, obs_seq);
        self.checked(out)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        let out = update_variant_a_b(self, self.interval, obs_seq, relevant_tp);
        self.checked(out)
    }

    /// The dead parked betas go first.
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        self.drop_dead_parked(obs_seq);
        let out = clean_up_a_b(self, frontier_tp, state);
        self.checked(out)
    }

    /// The dead parked betas go first.
    fn clean_below(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> CleanUp {
        self.drop_dead_parked(obs_seq);
        let out = clean_up_a_b(self, frontier_tp, &mut NoReport);
        self.checked(out)
    }

    /// The earliest run's first position: once the cut passes it the rule
    /// cuts the run back or drops it. A parked beta goes only once it is
    /// dead.
    fn next_death_tp(&self) -> Option<usize> {
        self.satisfactions.first().map(|run| run.lowest_tp)
    }

    fn first_run_beta(&self) -> Option<usize> {
        self.satisfactions.first().map(|run| run.lowest_tp)
    }

    /// The rule cuts a run back to its last beta once its earliest is dead
    /// and keeps the positions the run emitted: they reach below that beta.
    fn first_run_lowest(&self) -> Option<usize> {
        self.satisfactions.first().map(|run| run.lowest)
    }

    fn first_parked(&self) -> Option<usize> {
        self.parked.first().map(|(p, ())| p)
    }

    fn window_end(&self) -> Option<usize> {
        Some(self.interval.get_raw_end())
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (
            self.min_tp.unwrap_or(0),
            self.max_tp.unwrap_or(0),
            self.satisfactions.len(),
        )
    }
}

impl AgendaSlot for BetaSatisfactionA {
    fn slot(&self) -> Option<usize> {
        Some(band_edge(&self.satisfactions, self.min_tp, self.max_tp).max(self.parked.band_edge()))
    }
}

impl Banded for BetaSatisfactionA {
    // Mirrors update_variant_a_b's all-bands-rejected early return; the
    // parked conjunct is also the release gate, so a key that rejects the
    // band has nothing to release in it.
    fn band_reject(&self, lower: usize, upper: usize) -> bool {
        band_rejects(&self.satisfactions, self.min_tp, self.max_tp, lower, upper)
            && self.parked.band_rejects(lower, upper)
    }
}

impl OverlapFreeSequencesFuture for BetaSatisfactionAInf {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_a_inf(self, tp, self.interval, obs_seq)
    }

    /// An alike run of betas at a time (`RangeInsert for BetaSatisfactionAInf`).
    fn insert_betas(&mut self, ranges: &[TransmissionRange], obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_ranges(self, ranges, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        update_variant_a_inf(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        _frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        CleanUp::Keep
    }

    fn clean_below(&mut self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> CleanUp {
        CleanUp::Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1)
    }

    fn note_complete(&mut self, obs_seq: &mut ObservationSequence) {
        self.complete = complete_a_inf(self, obs_seq);
    }

    fn reads_from(&self) -> usize {
        let FutureSatAInf { tp, highest, init } = &self.satisfactions;
        if *init {
            (*tp).min(*highest)
        } else {
            0
        }
    }

    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_complete(&self, key: &crate::types::Valuation, band: Range<usize>, obs_seq: &mut ObservationSequence) {
        let missed = self.clone().update(obs_seq, band);
        assert!(missed.is_empty(), "EVENTUALLY [a,*): the key {key:?}, complete and out of the agenda, has verdicts {missed:?}");
    }
}

fn clean_up_0_b(
    betas: &mut BetaSatisfaction0,
    frontier_tp: usize,
    state: &mut impl CleanUpReport,
) -> CleanUp {
    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;
    loop {
        if let Some(beta) = betas.satisfactions.get(running_index) {
            if beta.highest < frontier_tp {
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
            state.register_remove();
            CleanUp::CleanUp
        } else {
            let _ = betas.satisfactions.drain(0..=up);
            betas.min_tp = new_min_tp_0(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            CleanUp::Keep
        }
    } else {
        CleanUp::Keep
    }
}

fn clean_up_a_b(
    betas: &mut BetaSatisfactionA,
    frontier_tp: usize,
    state: &mut impl CleanUpReport,
) -> CleanUp {
    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;

    loop {
        if let Some(beta) = betas.satisfactions.get_mut(running_index) {
            if beta.lowest_tp == beta.highest_tp {
                if beta.highest_tp < frontier_tp {
                    opt_up = Some(running_index);
                } else {
                    break;
                }
            } else {
                let lower_out = beta.lowest_tp < frontier_tp;
                let upper_out = beta.highest_tp < frontier_tp;

                if upper_out {
                    opt_up = Some(running_index);
                } else if lower_out {
                    state.register_modified();
                    beta.lowest_tp = beta.highest_tp;
                    break;
                } else {
                    break;
                }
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
        for run in &betas.satisfactions[..=up] {
            betas.settled.settle(run.lowest, run.highest);
        }
        if up + 1 == betas.satisfactions.len() {
            if betas.parked.is_empty() {
                state.register_remove();
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions.clear();
                betas.min_tp = None;
                betas.max_tp = None;
                CleanUp::Keep
            }
        } else {
            let _ = betas.satisfactions.drain(..=up);
            betas.min_tp = new_min_tp_a(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            CleanUp::Keep
        }
    } else {
        CleanUp::Keep
    }
}

// A bounded EVENTUALLY key's runs are well-formed between operations; its
// parked betas check themselves (`Parked`).

impl CheckedRuns for BetaSatisfaction0 {
    fn check(&self) {
        check_runs(&self.satisfactions, Stretch::Unused);
    }
}

impl CheckedRuns for BetaSatisfactionA {
    fn check(&self) {
        check_runs(&self.satisfactions, Stretch::Unused);
    }
}
