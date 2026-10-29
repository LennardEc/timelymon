use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::impl_checked_subscribers;
use crate::operators::data_structures::runs::range_insert::{insert_subscriber_betas, SubscriberKey};
use crate::operators::data_structures::runs::record::{CheckedRuns, Stretch};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{
    until_band_edge, until_band_rejects,
};
use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::until_due::{
    alpha_run_window, alpha_runs_trim, alpha_window, bounded_trim, bounded_window, bounded_window_reads,
    first_window_0, first_window_a, lowest, min_subscriber_tp, parked_resolution, retain_unsettled_0,
    retain_unsettled_a, until_item_window,
};
use crate::operators::due_clean::waiting;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{
    FutureSats0, FutureSatsA,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::{unbanded, AgendaSlot, Banded};
use std::ops::Range;

/// A key of UNTIL and of its aggregations. Its slot is its relevance
/// ceiling, in the time points of `insert_time`'s relevant range, and
/// `band_reject(lo, hi)` (`Banded`) is true only when `insert_time` over
/// `lo..hi` emits nothing, touches neither the key nor the timestamps and
/// leaves the parked betas parked.
pub trait OverlapFreePartialSequencesFuture: Banded {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>>;
    /// The betas of `ranges` for the subscriber `tuple`, leaving the state,
    /// and emitting every position as often, as `insert_beta` taking them
    /// one by one, ranges in order (`insert_ranges`).
    fn insert_betas(
        &mut self,
        tuple: &Valuation,
        ranges: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>>;
    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    /// The time points of `lo..=hi` at which `insert_time` reads a different
    /// alpha run, in increasing order; a variant that does not read the time
    /// point needs `lo` alone.
    fn time_anchors(&self, lo: usize, _hi: usize) -> Vec<usize> {
        vec![lo]
    }
    /// The sweep of the time message `m`: `insert_time` over `relevant_range`
    /// at each of its `time_anchors`, which for one time point is that one.
    /// One time point is one pass. A range makes several timestamps known at
    /// once, and a pass that merges a run into the next one takes up that
    /// one's own extension only in the following pass, as a sweep at its time
    /// point would have: the passes repeat until one emits nothing.
    fn insert_time_message(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        m: &TimeMessage,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let mut out = Vec::new();
        loop {
            let mut emitted = false;
            for tp in self.time_anchors(m.lo, m.hi) {
                let pass = self.insert_time(obs_seq, relevant_range.clone(), tp);
                emitted |= pass.iter().any(|(_, ranges)| ranges.iter().any(|r| !r.is_empty()));
                out.extend(pass);
            }
            if m.lo == m.hi || !emitted {
                return out;
            }
        }
    }
    /// End-of-stream pass: convert parked betas whose anchor windows are
    /// resolvable against the now-final ObservationSequence and return their
    /// verdict ranges. Called by the operator exactly once, when every input
    /// frontier is empty, right before the capability is dropped. Must be a
    /// no-op for state without parked entries and must never re-emit ranges.
    fn flush_parked(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
    /// The last gap at or below `tp` in the alpha runs, read where every time
    /// point up to `tp` is settled (`PartialSequence::settled_gap`).
    fn settled_gap(&mut self, tp: usize) -> Option<usize>;

    /// The due window of the state a visit would remove first (see
    /// `until_due`): the earliest of the windows of each subscriber's first
    /// record (and first parked beta, where the rule drops those) and of the
    /// earliest alpha. `None` when the key holds nothing and can go.
    fn key_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// The window of subscriber `tuple`'s first item alone. A beta insert
    /// changes no other subscriber, and the key's window already covers
    /// theirs, so the insert path lowers the key by this instead of walking
    /// every subscriber (development's 6e7794e4).
    fn subscriber_window(&self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// The earliest stored alpha.
    fn first_alpha(&self) -> Option<usize>;
    /// The window of the earliest stored alpha (the run it starts, for an
    /// unbounded window).
    fn first_alpha_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// Earliest stored item; it moves when a visit removed something.
    fn oldest_tp(&self) -> Option<usize>;
    /// The clean-up rule at a due-window visit: every record and parked beta
    /// whose own window `cut` covers goes (what the rule dropped behind the
    /// settled prefix), the alphas go from below while their windows are
    /// covered, and the key goes when it then holds nothing. Each window is
    /// computed from the item's current state; the key's filed window only
    /// scheduled the visit.
    fn clean_settled(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp;
    /// The operator converts the parked betas left at the end of the stream
    /// (`flush_parked`): a visit then converts a parked beta whose outcome is
    /// final, as the flush would, instead of dropping it, and keeps its
    /// verdicts until the operator takes them (`take_resolved`). Without the
    /// flush (the UNTIL aggregation) such a beta never emits, and a visit
    /// drops it.
    fn flushes_parked(&mut self) {}
    /// The verdicts the last due-window visit converted (`flushes_parked`),
    /// taken out. The operator emits them in the activation of the visit:
    /// their time points are settled, so its owed set or held capability can
    /// pass them as soon as the activation ends, and a verdict kept for the
    /// end-of-stream flush would come after its `SETTLED` line.
    fn take_resolved(&mut self) -> Vec<(Valuation, Vec<Range<usize>>)> {
        Vec::new()
    }
}

/// The verdict on a key after a visit: it goes when it holds nothing.
fn emptied<S>(alphas: &PartialSequence, subscribers: &HashMap<Vec<Constant>, S>) -> CleanUp {
    if alphas.is_empty() && subscribers.is_empty() {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

/// Bounded windows: drop the alphas from below whose windows `cut` covers,
/// none from `parked_from` on, the lowest start of a parked beta's alpha
/// stretch. A trim never drops an alpha that a parked beta's stretch still
/// starts at: the beta, finding the stretch before it starting above its own
/// start, would not take it for its own (`unpark_answer`) and would stay
/// parked when its timestamp arrives.
fn trim_bounded(alphas: &mut PartialSequence, cut: &SettledCut, b: usize, parked_from: Option<usize>, obs_seq: &mut ObservationSequence) {
    let Some(first) = alphas.satisfactions.first().map(|run| run.minimum_of()) else {
        return;
    };
    let Some(bound) = bounded_trim(cut, first, b, obs_seq) else {
        return;
    };
    let bound = match parked_from {
        Some(start) => start.checked_sub(1).map(|below| bound.min(below)),
        None => Some(bound),
    };
    if let Some(bound) = bound.filter(|bound| *bound >= first) {
        alphas.clean_up(bound);
    }
}

/// Unbounded windows: drop the alpha runs from below that lie between settled
/// holes.
fn trim_unbounded(alphas: &mut PartialSequence, cut: &SettledCut) {
    if let Some(hole) = alpha_runs_trim(cut, alphas) {
        alphas.clean_up(hole);
    }
}

fn first_alpha_bounded(alphas: &PartialSequence, b: usize, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
    let first = alphas.satisfactions.first()?.minimum_of();
    Some(alpha_window(obs_seq, first, first, b))
}

fn first_alpha_unbounded(alphas: &PartialSequence) -> Option<DueWindow> {
    let (first, last) = alphas.satisfactions.first()?.flatten();
    Some(alpha_run_window(first, last))
}

fn oldest<S>(alphas: &PartialSequence, subscribers: &HashMap<Vec<Constant>, S>, min_tp: impl Fn(&S) -> Option<usize>) -> Option<usize> {
    let first = alphas.satisfactions.first().map(|run| run.minimum_of());
    match (first, min_subscriber_tp(subscribers, min_tp)) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

pub fn init_overlap_free_partial_future(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.is_infinite() {
        if interval.get_start() == 0 {
            Box::new(BetaAlphaSequence0Inf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
            })
        } else {
            Box::new(BetaAlphaSequenceAInf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                resolved: Vec::new(),
                flushes: false,
            })
        }
    } else {
        if interval.get_start() == 0 {
            Box::new(BetaAlphaSequence0 {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                tp_ceiling: 0,
            })
        } else {
            Box::new(BetaAlphaSequenceA {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                tp_ceiling: 0,
                resolved: Vec::new(),
                flushes: false,
            })
        }
    }
}

pub struct BetaAlphaSequence0 {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval,
    // Agenda ceiling: at least every subscriber anchor tp. It only rises,
    // and a ceiling too high stays safe. Every writer of a subscriber anchor
    // must fold it into this ceiling, or the until agenda skips keys it must
    // visit.
    pub(crate) tp_ceiling: usize,
}

pub struct BetaAlphaSequence0Inf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
}

fn get_info_all_0(subs: &HashMap<Vec<Constant>, FutureSats0>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, fut)| {
        info.push((
            fut.satisfactions.len(),
            fut.min_tp.unwrap_or(0),
            fut.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_0(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, FutureSats0>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let fut = &subs[&key];
    vec![(
        fut.satisfactions.len(),
        fut.min_tp.unwrap_or(0),
        fut.max_tp.unwrap_or(0),
    )]
}

fn get_info_all_a(subs: &HashMap<Vec<Constant>, FutureSatsA>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, fut)| {
        info.push((
            fut.satisfactions.len(),
            fut.min_tp.unwrap_or(0),
            fut.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_a(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, FutureSatsA>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let fut = &subs[&key];
    vec![(
        fut.satisfactions.len(),
        fut.min_tp.unwrap_or(0),
        fut.max_tp.unwrap_or(0),
    )]
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0 {
    fn key_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        let mut window = first_alpha_bounded(&self.satisfactions, b, obs_seq);
        for s in self.subscribers.values() {
            window = lowest(window, first_window_0(s, |_, first, last| bounded_window(obs_seq, first, last, b)));
        }
        window
    }

    fn subscriber_window(&self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        first_window_0(self.subscribers.get(tuple)?, |_, first, last| bounded_window(obs_seq, first, last, b))
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.satisfactions.first().map(|run| run.minimum_of())
    }

    fn first_alpha_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        first_alpha_bounded(&self.satisfactions, self.interval.get_raw_end(), obs_seq)
    }

    fn oldest_tp(&self) -> Option<usize> {
        oldest(&self.satisfactions, &self.subscribers, |s| s.min_tp)
    }

    fn clean_settled(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let b = self.interval.get_raw_end();
        retain_unsettled_0(&mut self.subscribers, |_, first, last| {
            bounded_window(obs_seq, first, last, b).settled_in(cut)
        });
        // a window from 0 parks no beta
        trim_bounded(&mut self.satisfactions, cut, b, None, obs_seq);
        let out = emptied(&self.satisfactions, &self.subscribers);
        self.checked(out)
    }

    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_0_b::insert_alpha_variant(self, tps, obs_seq);
        self.checked(out)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let out = self.insert_subscriber_beta(tuple, tp, obs_seq);
        self.checked(out)
    }

    /// An alike run of a subscriber's betas at a time (`insert_subscriber_betas`).
    fn insert_betas(
        &mut self,
        tuple: &Valuation,
        ranges: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_subscriber_betas(self, tuple, ranges, obs_seq)
    }

    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_0_b::update_time_variant(self, obs_seq, relevant_range, tp);
        self.checked(out)
    }

    fn flush_parked(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        vec![] // the 0-variants have no parked state
    }

    fn clean_up(self: &mut Self, frontier_tp: usize) -> CleanUp {
        let out = variant_0_b::clean_up(self, frontier_tp);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn settled_gap(&mut self, tp: usize) -> Option<usize> {
        self.satisfactions.settled_gap(tp)
    }
}

impl AgendaSlot for BetaAlphaSequence0 {
    fn slot(&self) -> Option<usize> {
        Some(until_band_edge(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.tp_ceiling,
        ))
    }
}

impl Banded for BetaAlphaSequence0 {
    fn band_reject(&self, lower: usize, _upper: usize) -> bool {
        until_band_rejects(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.tp_ceiling,
            lower,
        )
    }
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0Inf {
    fn key_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let alphas = &self.satisfactions;
        let mut window = first_alpha_unbounded(alphas);
        for s in self.subscribers.values() {
            window = lowest(
                window,
                first_window_0(s, |seq, _, last| until_item_window(false, alphas, seq, last, obs_seq)),
            );
        }
        window
    }

    fn subscriber_window(&self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let alphas = &self.satisfactions;
        first_window_0(self.subscribers.get(tuple)?, |seq, _, last| {
            until_item_window(false, alphas, seq, last, obs_seq)
        })
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.satisfactions.first().map(|run| run.minimum_of())
    }

    fn first_alpha_window(&self, _obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        first_alpha_unbounded(&self.satisfactions)
    }

    fn oldest_tp(&self) -> Option<usize> {
        oldest(&self.satisfactions, &self.subscribers, |s| s.min_tp)
    }

    fn clean_settled(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let alphas = &self.satisfactions;
        retain_unsettled_0(&mut self.subscribers, |seq, _, last| {
            until_item_window(false, alphas, seq, last, obs_seq).settled_in(cut)
        });
        trim_unbounded(&mut self.satisfactions, cut);
        let out = emptied(&self.satisfactions, &self.subscribers);
        self.checked(out)
    }

    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_0_inf::insert_alpha_variant(self, tps);
        self.checked(out)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let out = self.insert_subscriber_beta(tuple, tp, obs_seq);
        self.checked(out)
    }

    /// An alike run of a subscriber's betas at a time (`insert_subscriber_betas`).
    fn insert_betas(
        &mut self,
        tuple: &Valuation,
        ranges: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_subscriber_betas(self, tuple, ranges, obs_seq)
    }

    fn insert_time(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_range: Range<usize>,
        _tp: usize,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        vec![]
    }

    fn flush_parked(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        vec![] // the 0-variants have no parked state
    }

    fn clean_up(self: &mut Self, frontier_tp: usize) -> CleanUp {
        let out = variant_0_inf::clean_up(self, frontier_tp);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn settled_gap(&mut self, tp: usize) -> Option<usize> {
        self.satisfactions.settled_gap(tp)
    }
}

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
    // Agenda ceiling: at least every subscriber anchor (current_tp / parked
    // tp). It only rises, and a ceiling too high stays safe. Every writer of
    // an anchor must fold it into this ceiling (see the fold of its
    // SubscriberKey).
    pub(crate) tp_ceiling: usize,
    /// See `BetaAlphaSequenceAInf::resolved`.
    pub(crate) resolved: Vec<(Valuation, Vec<Range<usize>>)>,
    /// See `BetaAlphaSequenceAInf::flushes`.
    pub(crate) flushes: bool,
}

pub struct BetaAlphaSequenceAInf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
    /// Verdicts of parked betas a due-window visit converted, until the
    /// operator takes them after the visit (`take_resolved`); the
    /// end-of-stream flush (`flush_parked`) takes what is left, with the
    /// conversions it makes.
    pub(crate) resolved: Vec<(Valuation, Vec<Range<usize>>)>,
    /// The operator converts the parked betas left at the end of the stream
    /// (`flushes_parked`).
    pub(crate) flushes: bool,
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceA {
    fn key_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        let mut window = first_alpha_bounded(&self.satisfactions, b, obs_seq);
        for s in self.subscribers.values() {
            window = lowest(window, first_window_a(s, true, |_, first, last| bounded_window(obs_seq, first, last, b)));
        }
        // Verdicts a visit converted hold the key until they are taken.
        window.or((!self.resolved.is_empty()).then(waiting))
    }

    fn subscriber_window(&self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        first_window_a(self.subscribers.get(tuple)?, true, |_, first, last| bounded_window(obs_seq, first, last, b))
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.satisfactions.first().map(|run| run.minimum_of())
    }

    fn first_alpha_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        first_alpha_bounded(&self.satisfactions, self.interval.get_raw_end(), obs_seq)
    }

    fn oldest_tp(&self) -> Option<usize> {
        oldest(&self.satisfactions, &self.subscribers, |s| s.exact_min_tp())
    }

    fn clean_settled(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let b = self.interval.get_raw_end();
        // Parked betas whose outcome is final are resolved first: the runs
        // are the dedup memory such a conversion merges into.
        let flushes = self.flushes;
        let resolved = variant_a_b::resolve_parked(self, obs_seq, cut, flushes);
        self.resolved.extend(resolved);
        // A parked beta left dies with its window, as behind the settled
        // prefix (`clean_up` drops it once its window is passed).
        retain_unsettled_a(&mut self.subscribers, cut, obs_seq, Some(&bounded_window_reads(b)), |_, first, last, obs_seq| {
            bounded_window(obs_seq, first, last, b)
        });
        // the parked betas that stay keep the alphas their stretches start at
        let parked_from = self.subscribers.values().filter_map(|s| s.parked.min_anchor()).min();
        trim_bounded(&mut self.satisfactions, cut, b, parked_from, obs_seq);
        let out = if self.resolved.is_empty() {
            emptied(&self.satisfactions, &self.subscribers)
        } else {
            CleanUp::Keep
        };
        self.checked(out)
    }

    fn flushes_parked(&mut self) {
        self.flushes = true;
    }

    fn take_resolved(&mut self) -> Vec<(Valuation, Vec<Range<usize>>)> {
        std::mem::take(&mut self.resolved)
    }

    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_a_b::insert_alpha_variant(self, tps, obs_seq);
        self.checked(out)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let out = self.insert_subscriber_beta(tuple, tp, obs_seq);
        self.checked(out)
    }

    /// An alike run of a subscriber's betas at a time (`insert_subscriber_betas`).
    fn insert_betas(
        &mut self,
        tuple: &Valuation,
        ranges: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_subscriber_betas(self, tuple, ranges, obs_seq)
    }

    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_a_b::update_time_variant(self, obs_seq, relevant_range, tp);
        self.checked(out)
    }

    fn time_anchors(&self, lo: usize, hi: usize) -> Vec<usize> {
        self.satisfactions.prefix_anchors(lo, hi)
    }

    fn flush_parked(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let mut res = std::mem::take(&mut self.resolved);
        res.extend(variant_a_b::flush_parked(self, obs_seq));
        self.checked(res)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize) -> CleanUp {
        let out = variant_a_b::clean_up(self, frontier_tp);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn settled_gap(&mut self, tp: usize) -> Option<usize> {
        self.satisfactions.settled_gap(tp)
    }
}

impl AgendaSlot for BetaAlphaSequenceA {
    fn slot(&self) -> Option<usize> {
        Some(until_band_edge(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.tp_ceiling,
        ))
    }
}

impl Banded for BetaAlphaSequenceA {
    fn band_reject(&self, lower: usize, _upper: usize) -> bool {
        until_band_rejects(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.tp_ceiling,
            lower,
        )
    }
}

unbanded!(BetaAlphaSequence0Inf, BetaAlphaSequenceAInf);

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceAInf {
    fn key_window(&self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let alphas = &self.satisfactions;
        let mut window = first_alpha_unbounded(alphas);
        for s in self.subscribers.values() {
            window = lowest(
                window,
                first_window_a(s, false, |seq, _, last| until_item_window(true, alphas, seq, last, obs_seq)),
            );
        }
        // Parked betas stay until their outcome is final (`clean_up` never
        // dropped them), and verdicts a visit converted until they are taken:
        // a key holding only those waits for its parked betas' resolution
        // windows, or for the end.
        let parked = self.subscribers.values().fold(None, |acc, s| {
            lowest(acc, s.parked.first().map(|(tp, bound)| parked_resolution(None, alphas, bound.at(tp), tp, obs_seq)))
        });
        window = lowest(window, parked);
        window.or((!self.resolved.is_empty()).then(waiting))
    }

    fn subscriber_window(&self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let alphas = &self.satisfactions;
        first_window_a(self.subscribers.get(tuple)?, false, |seq, _, last| {
            until_item_window(true, alphas, seq, last, obs_seq)
        })
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.satisfactions.first().map(|run| run.minimum_of())
    }

    fn first_alpha_window(&self, _obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        first_alpha_unbounded(&self.satisfactions)
    }

    fn oldest_tp(&self) -> Option<usize> {
        oldest(&self.satisfactions, &self.subscribers, |s| s.exact_min_tp())
    }

    fn clean_settled(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        // Parked betas whose outcome is final are resolved first (see
        // BetaAlphaSequenceA).
        let flushes = self.flushes;
        let resolved = variant_a_inf::resolve_parked(self, obs_seq, cut, flushes);
        self.resolved.extend(resolved);
        let alphas = &self.satisfactions;
        retain_unsettled_a(&mut self.subscribers, cut, obs_seq, None, |seq, _, last, obs_seq| {
            until_item_window(true, alphas, seq, last, obs_seq)
        });
        trim_unbounded(&mut self.satisfactions, cut);
        let out = if self.resolved.is_empty() {
            emptied(&self.satisfactions, &self.subscribers)
        } else {
            CleanUp::Keep
        };
        self.checked(out)
    }

    fn flushes_parked(&mut self) {
        self.flushes = true;
    }

    fn take_resolved(&mut self) -> Vec<(Valuation, Vec<Range<usize>>)> {
        std::mem::take(&mut self.resolved)
    }

    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_a_inf::insert_alpha_variant(self, tps, obs_seq);
        self.checked(out)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        let out = self.insert_subscriber_beta(tuple, tp, obs_seq);
        self.checked(out)
    }

    /// An alike run of a subscriber's betas at a time (`insert_subscriber_betas`).
    fn insert_betas(
        &mut self,
        tuple: &Valuation,
        ranges: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_subscriber_betas(self, tuple, ranges, obs_seq)
    }

    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_a_inf::update_time_variant(self, obs_seq, relevant_range, tp);
        self.checked(out)
    }

    fn time_anchors(&self, lo: usize, hi: usize) -> Vec<usize> {
        self.satisfactions.prefix_anchors(lo, hi)
    }

    fn flush_parked(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let mut res = std::mem::take(&mut self.resolved);
        res.extend(variant_a_inf::flush_parked(self, obs_seq));
        self.checked(res)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize) -> CleanUp {
        let out = variant_a_inf::clean_up(self, frontier_tp);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn settled_gap(&mut self, tp: usize) -> Option<usize> {
        self.satisfactions.settled_gap(tp)
    }
}

// Every UNTIL key's subscriber runs are well-formed between operations;
// a run's `seq` is the end of its alpha stretch.
impl_checked_subscribers!(BetaAlphaSequence0, Stretch::Kept);
impl_checked_subscribers!(BetaAlphaSequence0Inf, Stretch::Kept);
impl_checked_subscribers!(BetaAlphaSequenceA, Stretch::Kept);
impl_checked_subscribers!(BetaAlphaSequenceAInf, Stretch::Kept);
