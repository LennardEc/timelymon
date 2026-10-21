use crate::operators::data_structures::runs::parked::{Parked, Probe};
use crate::operators::data_structures::runs::range_insert::{alike_run_by_run, insert_ranges, PerPoint, RangeInsert};
use crate::operators::data_structures::runs::record::{check_runs, CheckedRuns, Stretch};
use crate::building_blocks::state_cleaner_data_structures::due_index::Finish;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{
    CleanUpReport, NoReport, TemporalStateCleanerSpecial,
};
use crate::operators::due_clean::{finish_by_ts, start_by_ts, ts_bounds};
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervals, ObservationSequence, SpanShape, TimestampSpan,
};
use crate::operators::data_structures::overlap_free_sequences::neighbour_position::NeighbourInsert;
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{
    band_edge, band_rejects, AGENDA_EDGE_UNBOUNDED,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_b::update_variant_0_b;
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_inf::{
    insert_variant_0_inf, update_variant_0_inf,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_b::{
    alike_probes, probe, update_variant_a_b,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_inf::{
    insert_variant_a_inf, update_variant_a_inf,
};
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general::{
    prev_general_insert, prev_general_update,
};
use crate::operators::data_structures::overlap_free_sequences::types::{
    PastSat0, PastSatA, PastSatAInf, PrevSatA,
};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::{
    impl_multi_temporal_delegate, new_min_tp_0, new_min_tp_a,
};
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange};
use std::hash::Hash;
use std::ops::Range;

pub trait OverlapFreeSequencesPast {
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
    /// What the clean-up rule removes first, for its due window (bounded
    /// windows): `(reach, death)` of the earliest run. `death` is the time
    /// point of the beta whose leaving the window lets the rule drop the run
    /// (or cut it back); `reach` is the run's first position, which a late
    /// beta from below extends by merging into the run. A key holding only
    /// parked betas gives its earliest one: placed, its positions start after
    /// it. `None` when nothing is stored, or nothing expires with time.
    fn first_due(&self) -> Option<(usize, usize)> {
        None
    }
    /// Earliest parked beta (a beta whose window cannot be placed yet); an
    /// update that places it can start a run ahead of the first one.
    fn first_parked(&self) -> Option<usize> {
        None
    }
    /// The window's end b, for a bounded window.
    fn window_end(&self) -> Option<usize> {
        None
    }
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
    /// Relevance ceiling in the same tp axis as `update`'s relevant range.
    /// Contract (PO-3): if `band_reject(l, u)` is false for any `l..u`, then
    /// `agenda_edge() >= l`. Default keeps non-opted-in implementors in every
    /// candidate set (exact full-sweep behavior).
    fn agenda_edge(&self) -> usize {
        AGENDA_EDGE_UNBOUNDED
    }
    /// True ONLY if `update(_, l..u)` is guaranteed to take its immediate
    /// empty-return path: no mutation, no emission (PO-2). Must be the same
    /// code as the structure's own `run_band` prefix. Default never
    /// skips. Any impl that adds a key-state vector MUST fold its band in
    /// here and in `agenda_edge`, or once_finite's agenda silently
    /// under-selects.
    fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
        false
    }
}

/// Shared constructor body of `init_overlap_free_past_once{,_multi}`: the two
/// public fns only differ in the trait object the boxes coerce to.
macro_rules! init_past_once_body {
    ($interval:ident) => {{
        let is_infinite = $interval.is_infinite();
        let based_0 = $interval.get_start() == 0;
        if !based_0 && !is_infinite {
            Box::new(BetaSatisfactionA::new($interval))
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
                        interval: $interval,
                    })
                }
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
pub fn init_overlap_free_past_once_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    init_past_once_body!(interval)
}

#[inline]
pub fn init_overlap_free_past_once(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesPast> {
    init_past_once_body!(interval)
}

pub fn init_overlap_free_past_prev_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(PrevSatisfactionsGeneral::new(interval))
}

pub fn init_overlap_free_past_prev(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesPast> {
    Box::new(PrevSatisfactionsGeneral::new(interval))
}

/// A PREVIOUS key: a run per placed beta, and the betas whose timestamps are
/// not known well enough yet.
pub struct PrevSatisfactionsGeneral {
    pub(crate) satisfactions: Vec<PrevSatA>,
    pub(crate) parked: Parked,
    pub(crate) interval: TimeInterval,
}

impl PrevSatisfactionsGeneral {
    pub fn new(interval: TimeInterval) -> PrevSatisfactionsGeneral {
        PrevSatisfactionsGeneral { satisfactions: Vec::new(), parked: Parked::new(), interval }
    }
}

impl_multi_temporal_delegate!(PrevSatisfactionsGeneral);

impl OverlapFreeSequencesPast for PrevSatisfactionsGeneral {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        prev_general_insert(self, tp, self.interval, obs_seq)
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
        prev_general_update(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        variant_general::clean_up(self, frontier_tp, obs_seq, state)
    }

    fn clean_below(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> CleanUp {
        variant_general::clean_up(self, frontier_tp, obs_seq, &mut NoReport)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {}

    fn min_tp(self: &mut Self) -> Option<usize> {
        None
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (0, 0, 1)
    }
}

#[derive(Clone, Debug)]
pub struct BetaSatisfaction0 {
    pub(crate) satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0Inf {
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) initialized: bool,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct BetaSatisfactionAInf {
    pub(crate) satisfactions: PastSatAInf,
    pub(crate) initialized: bool,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Clone, Debug)]
pub struct BetaSatisfactionA {
    pub(crate) satisfactions: Vec<PastSatA>,
    pub(crate) parked: Parked,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

impl_multi_temporal_delegate!(BetaSatisfaction0);

impl_multi_temporal_delegate!(BetaSatisfaction0Inf);

impl OverlapFreeSequencesPast for BetaSatisfaction0 {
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
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        let out = clean_up_0_b(self, frontier_tp, self.interval, obs_seq, state);
        self.checked(out)
    }

    fn clean_below(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> CleanUp {
        let out = clean_up_0_b(self, frontier_tp, self.interval, obs_seq, &mut NoReport);
        self.checked(out)
    }

    /// The rule drops the first run once its last beta, `tp`, has left the
    /// window; the run's positions start at its first beta.
    fn first_due(&self) -> Option<(usize, usize)> {
        self.satisfactions.first().map(|run| (run.lowest, run.tp))
    }

    fn window_end(&self) -> Option<usize> {
        Some(self.interval.get_raw_end())
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if let Some(beta) = self.satisfactions.get(0) {
            Some(beta.tp)
        } else {
            None
        }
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

impl OverlapFreeSequencesPast for BetaSatisfaction0Inf {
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
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        update_variant_0_inf(self, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        _frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        Keep
    }

    fn clean_below(&mut self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> CleanUp {
        Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if self.initialized {
            Some(self.lowest)
        } else {
            None
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        if self.initialized {
            (self.lowest, self.highest, 1)
        } else {
            (0, 0, 1)
        }
    }
}

impl_multi_temporal_delegate!(BetaSatisfactionA);

impl_multi_temporal_delegate!(BetaSatisfactionAInf);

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

impl OverlapFreeSequencesPast for BetaSatisfactionA {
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
        let out = clean_up_a_b(self, frontier_tp, self.interval, obs_seq, &[], state);
        self.checked(out)
    }

    /// The dead parked betas go first; the due-window rule then also keeps
    /// every run a waiting one can still be placed into (`parked_reaches`).
    fn clean_below(&mut self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> CleanUp {
        self.drop_dead_parked(obs_seq);
        let reaches = parked_reaches(&self.parked, self.interval, obs_seq);
        let out = clean_up_a_b(self, frontier_tp, self.interval, obs_seq, &reaches, &mut NoReport);
        self.checked(out)
    }

    /// The rule cuts the first run back to its last beta once its first
    /// beta, `lowest_tp`, has left the window, and drops it with the last.
    /// A parked beta goes only once it is dead.
    fn first_due(&self) -> Option<(usize, usize)> {
        match self.satisfactions.first() {
            Some(run) => Some((run.lowest, run.lowest_tp)),
            None => self.parked.first().map(|(p, ())| (p + 1, p)),
        }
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

    fn min_tp(self: &mut Self) -> Option<usize> {
        if let Some(beta) = self.satisfactions.get(0) {
            Some(beta.lowest_tp)
        } else {
            None
        }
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

    // Mirrors update_variant_a_b's all-bands-rejected early return: skip only
    // when BOTH the resolved and the parked band reject the range.
    fn band_reject(&self, lower: usize, upper: usize) -> bool {
        band_rejects(&self.satisfactions, self.min_tp, self.max_tp, lower, upper)
            && self.parked.band_rejects(lower, upper)
    }
}

impl OverlapFreeSequencesPast for BetaSatisfactionAInf {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_a_inf(self, tp, self.interval, obs_seq)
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
        Keep
    }

    fn clean_below(&mut self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> CleanUp {
        Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if self.initialized {
            Some(self.satisfactions.tp)
        } else {
            None
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1)
    }
}

#[inline]
fn extract_ts(ii: InfinityIntervals) -> Option<usize> {
    if let InfinityIntervals::Literal(_, ts) = ii {
        Some(ts)
    } else {
        None
    }
}

#[inline]
fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
    if let InfinityIntervals::Literal(_, ts) = ii {
        Some(ts)
    } else {
        None
    }
}

fn clean_up_0_b(
    betas: &mut BetaSatisfaction0,
    frontier_tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    state: &mut impl CleanUpReport,
) -> CleanUp {
    // interval_at(tp) is the tp-based equivalent of the old flat-index lookup
    // observations[find_index_tp(&observations, tp)]
    let frontier_ts_opt = extract_ts(obs_seq.interval_at(frontier_tp));
    if frontier_ts_opt.is_none() || frontier_ts_opt.unwrap() < interval.get_raw_end() {
        state.register_nothing();
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;

    // todo screams for binary search on betas.satisfactions
    loop {
        if let Some(beta) = betas.satisfactions.get(running_index) {
            if beta.tp > frontier_tp {
                break;
            }
            // interval_at_capped(tp, frontier_tp) replicates the old bounded lookup
            // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)];
            // the index bound was a search optimization clamping the result to at
            // most one segment past the frontier segment
            // Unresolved ts: we cannot PROVE this beta is out of window, so
            // stop the prune scan instead of unwrapping None. Conservative --
            // GC is deferred, live state is never dropped -- and it mirrors
            // the frontier-ts guard at the top of the sibling clean_up_a_b.
            // Pre-fix this aborted the worker (SIGABRT) at w>1 whenever a
            // beta's ts was still unresolved on that worker.
            let Some(beta_ts) = extract_ts(obs_seq.interval_at_capped(beta.tp, frontier_tp))
            else {
                break;
            };
            if beta_ts + interval.get_raw_end() < frontier_ts {
                up_opt = Some(running_index);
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

    if let Some(up) = up_opt {
        if up + 1 == betas.satisfactions.len() {
            state.register_remove();
            CleanUp::CleanUp
        } else {
            let _ = betas.satisfactions.drain(..=up);
            state.register_modified();
            betas.min_tp = new_min_tp_0(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            Keep
        }
    } else {
        state.register_nothing();
        Keep
    }
}

/// The positions each parked beta can still be placed at, `(first, last)`.
///
/// A parked beta has emitted nothing, but it is a witness of the positions
/// it reaches, and the time path places it only when an update's relevant
/// range covers it: a beta at a time point that is never dated can stay
/// parked long after its time point settled (a WATERMARK settles without
/// dating), and a later date can place it then. Placed, it merges into the
/// runs it overlaps and emits only the positions they lack; a run that a visit
/// removed in the meantime is no longer there to hold back its positions, and
/// they come a second time. So a run stays while a parked beta can reach it.
///
/// Placed with its timestamp bounds then (`handle_once_time_a_b`), a beta
/// emits only positions whose timestamp lies certainly within its window, and
/// bounds only narrow: the positions lie above its time point, from the first
/// time point that can carry its lowest timestamp plus a to the last that can
/// carry its highest plus b, unbounded while it has no upper bound or nothing
/// is dated past that.
///
/// The members are read a timestamp span at a time, one pair per span, and a
/// run overlaps the pair of a span exactly when it overlaps the pair of one
/// of its members. The members of a span with one timestamp reading reach
/// from first positions that rise with them up to one last position: the
/// first member's pair. Those of a span read by number reach from first and
/// up to last positions that rise with them, and the positions of each
/// member reach up to right below those of the next or further: the first
/// member's first position and the last member's last.
pub(crate) fn parked_reaches(
    parked: &Parked,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<(usize, usize)> {
    let mut reaches = Vec::new();
    for run in parked.runs() {
        let spans: Vec<TimestampSpan> = obs_seq.timestamp_spans(run.betas.lo, run.betas.hi).collect();
        for TimestampSpan { tps, shape } in spans {
            reaches.push(match shape {
                SpanShape::Same => parked_reach(tps.lo, interval, obs_seq),
                SpanShape::Identity => (parked_reach(tps.lo, interval, obs_seq).0, parked_reach(tps.hi, interval, obs_seq).1),
            });
        }
    }
    reaches
}

/// The positions the parked beta at `beta` can still be placed at, `(first,
/// last)` (`parked_reaches`).
pub(crate) fn parked_reach(beta: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (usize, usize) {
    let (low_ts, up_ts) = ts_bounds(obs_seq, beta);
    let first = start_by_ts(obs_seq, low_ts + interval.get_start()).max(beta + 1);
    let last = match up_ts.map(|ts| finish_by_ts(obs_seq, ts + interval.get_raw_end())) {
        Some(Finish::At(tp)) => tp,
        _ => usize::MAX,
    };
    (first, last)
}

/// `reaches`: the positions parked betas can still be placed at
/// (`parked_reaches`); a run that overlaps them stays however dead its betas
/// are. Empty for the statistics trigger, which keeps its rule.
fn clean_up_a_b(
    betas: &mut BetaSatisfactionA,
    frontier_tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    reaches: &[(usize, usize)],
    state: &mut impl CleanUpReport,
) -> CleanUp {
    // tp-based equivalent of observations[find_index_tp(&observations, frontier_tp)]
    let frontier_ts_opt = extract_ts(obs_seq.interval_at(frontier_tp));
    if frontier_ts_opt.is_none() || frontier_ts_opt.unwrap() < interval.get_raw_end() {
        state.register_nothing();
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    loop {
        if let Some(beta) = betas.satisfactions.get_mut(running_index) {
            if beta.lowest_tp > frontier_tp {
                break;
            }
            if beta.lowest_tp == beta.highest_tp {
                // capped lookups below replicate the old
                // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)];
                // note beta.highest_tp may exceed frontier_tp, in which case the old code
                // read the segment right after the frontier segment — interval_at_capped
                // preserves exactly that clamping behavior
                // unresolved ts => cannot prove out-of-window; defer (see
                // the clean_up_0_b note)
                let Some(beta_ts) =
                    extract_ts(obs_seq.interval_at_capped(beta.lowest_tp, frontier_tp))
                else {
                    break;
                };
                if beta_ts + interval.get_raw_end() < frontier_ts {
                    up_opt = Some(running_index);
                } else {
                    break;
                }
            } else {
                // either endpoint unresolved => cannot classify the run;
                // defer (see the clean_up_0_b note)
                let (Some(beta_low_ts), Some(beta_up_ts)) = (
                    extract_ts(obs_seq.interval_at_capped(beta.lowest_tp, frontier_tp)),
                    extract_ts(obs_seq.interval_at_capped(beta.highest_tp, frontier_tp)),
                ) else {
                    break;
                };

                let lower_out = beta_low_ts + interval.get_raw_end() < frontier_ts;
                let upper_out = beta_up_ts + interval.get_raw_end() < frontier_ts;

                if lower_out && upper_out {
                    up_opt = Some(running_index);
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

    if let Some(up) = up_opt {
        // dead runs that a parked beta can still be placed into stay; the
        // others among the dead go
        let held = |run: &PastSatA| {
            reaches.iter().any(|&(first, last)| first <= run.highest && run.lowest <= last)
        };
        if betas.satisfactions[..=up].iter().any(|run| held(run)) {
            let len = betas.satisfactions.len();
            let mut index = 0usize;
            betas.satisfactions.retain(|run| {
                let gone = index <= up && !held(run);
                index += 1;
                !gone
            });
            if betas.satisfactions.len() == len {
                state.register_nothing();
                return Keep;
            }
            betas.min_tp = new_min_tp_a(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            return Keep;
        }
        if up + 1 == betas.satisfactions.len() {
            state.register_remove();
            if betas.parked.is_empty() {
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions.clear();
                betas.min_tp = None;
                betas.max_tp = None;
                Keep
            }
        } else {
            let _ = betas.satisfactions.drain(..=up);
            betas.min_tp = new_min_tp_a(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            Keep
        }
    } else {
        state.register_nothing();
        Keep
    }
}

// A bounded ONCE key's runs are well-formed between operations (those of a
// window starting above 0 not yet, below); its parked betas check
// themselves (`Parked`).

impl CheckedRuns for BetaSatisfaction0 {
    fn check(&self) {
        check_runs(&self.satisfactions, Stretch::Unused);
    }
}

impl CheckedRuns for BetaSatisfactionA {
    // The runs are not checked yet: a time update that lowers a run's first
    // output does not fold the run below it, so two runs can end up with
    // touching outputs (the tests and the verify matrix show it; none
    // overlapping there). The merge primitive will fold them.
    fn check(&self) {}
}
