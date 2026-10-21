use crate::operators::data_structures::runs::parked::{Parked, Probe};
use crate::operators::data_structures::runs::range_insert::{alike_run_by_run, insert_ranges, PerPoint, RangeInsert};
use crate::operators::data_structures::runs::record::{check_runs, CheckedRuns, Stretch};
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{
    CleanUpReport, NoReport, TemporalStateCleanerSpecial,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{
    band_edge, band_rejects, AGENDA_EDGE_UNBOUNDED,
};
use crate::operators::data_structures::observation_sequence::{inside_tp, InfinityIntervals, ObservationSequence, TimestampSpan};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_b::update_variant_0_b;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_inf::insert_variant_0_inf;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_b::{
    alike_probes, probe, update_variant_a_b,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_inf::{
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
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange};
use std::ops::Range;

pub trait OverlapFreeSequencesFuture {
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
    /// The earliest parked beta whose time point is not dated. Dates arriving
    /// around it narrow its timestamp, and an update can then place it,
    /// reading its own bounds and the dates of the positions in its window
    /// (see `eventually_due::ParkedReads`).
    fn first_parked_undated(&self, _obs_seq: &mut ObservationSequence) -> Option<usize> {
        None
    }
    /// The window's end b for a bounded window, `None` for an unbounded one.
    fn window_end(&self) -> Option<usize> {
        None
    }
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
    /// Relevance ceiling in the same tp axis as `update`'s relevant range.
    /// Contract (PO-E3): if `band_reject(l, u)` is false, agenda_edge() >= l.
    /// Default keeps non-opted-in implementors (next, Inf variants) in every
    /// candidate set.
    fn agenda_edge(&self) -> usize {
        AGENDA_EDGE_UNBOUNDED
    }
    /// True ONLY if `update(_, l..u)` is guaranteed to take its immediate
    /// empty-return path: no mutation, no emission, no parked release
    /// (PO-E2/E9). Must be the same code as the structure's own run_band
    /// prefix. Default never skips.
    fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
        false
    }
}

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
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

impl BetaSatisfactionA {
    pub fn new(interval: TimeInterval) -> BetaSatisfactionA {
        BetaSatisfactionA { satisfactions: Vec::new(), parked: Parked::new(), min_tp: None, max_tp: None, interval }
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

    fn agenda_edge(&self) -> usize {
        band_edge(&self.satisfactions, self.min_tp, self.max_tp)
    }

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

    /// The first member without a timestamp (`parked_without_timestamp`).
    ///
    /// The members are read a timestamp span at a time: the members of a span
    /// read their segments alike, or each has its own number as its
    /// timestamp, so the first member of a span is without a timestamp
    /// exactly when every member is.
    fn first_parked_undated(&self, obs_seq: &mut ObservationSequence) -> Option<usize> {
        self.parked.runs().iter().find_map(|run| {
            let spans: Vec<TimestampSpan> = obs_seq.timestamp_spans(run.betas.lo, run.betas.hi).collect();
            spans.into_iter().map(|span| span.tps.lo).find(|tp| parked_without_timestamp(*tp, obs_seq))
        })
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

    fn agenda_edge(&self) -> usize {
        band_edge(&self.satisfactions, self.min_tp, self.max_tp).max(self.parked.band_edge())
    }

    // Mirrors update_variant_a_b's all-bands-rejected early return; the
    // parked conjunct is also the release gate, so a rejected key has
    // provably nothing releasable (PO-E9).
    fn band_reject(&self, lower: usize, upper: usize) -> bool {
        band_rejects(&self.satisfactions, self.min_tp, self.max_tp, lower, upper)
            && self.parked.band_rejects(lower, upper)
    }
}

/// Whether the parked beta at `tp` is without a timestamp: the sequence
/// knows its time point only as lying inside a segment of time points, not
/// with a timestamp of its own. Below the kept history the sequence answers
/// with its first segment, which lies above the time point: a beta there
/// counts as having a timestamp.
pub(crate) fn parked_without_timestamp(tp: usize, obs_seq: &ObservationSequence) -> bool {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(..) => false,
        segment => inside_tp(&segment, tp),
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

// A bounded EVENTUALLY key's runs are well-formed between operations (those
// of a window starting above 0 not yet, below); its parked betas check
// themselves (`Parked`).

impl CheckedRuns for BetaSatisfaction0 {
    fn check(&self) {
        check_runs(&self.satisfactions, Stretch::Unused);
    }
}

impl CheckedRuns for BetaSatisfactionA {
    // The runs are not checked yet: a time update that raises a run's last
    // output does not fold the run above it, so two runs can end up with
    // touching outputs, and on the verify matrix once with overlapping ones
    // (positions emitted twice). The merge primitive will fold them.
    fn check(&self) {}
}
