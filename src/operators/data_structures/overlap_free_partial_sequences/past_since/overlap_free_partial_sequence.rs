use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::impl_checked_subscribers;
use crate::operators::data_structures::runs::range_insert::{insert_subscriber_betas, SubscriberKey};
use crate::operators::data_structures::runs::record::{CheckedRuns, Stretch};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{
    due_state_0, due_state_a, due_state_of, inner_past_a_min_tp, inner_past_min_tp,
    since_band_edge, since_band_rejects, PastSats0, PastSatsA, SinceDueState,
};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::{unbanded, AgendaSlot, Banded};
use crate::state::store::KeyedStore;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::variant_0_b::Reach;
use std::ops::Range;

/// A key of SINCE and of its aggregations. Its slot is its relevance
/// ceiling, in the axis of `insert_time`'s relevant range, and
/// `band_reject(lo, hi)` (`Banded`) is true only when `insert_time` over
/// `lo..hi` emits nothing and touches neither the key nor the timestamps.
pub trait OverlapFreePartialSequencesPast: Banded {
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
    /// once; a run that swallows the next one applies that one's own
    /// extension in the same pass, and the passes repeat until one emits
    /// nothing.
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
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn min_tp(self: &mut Self) -> Option<usize>;
    /// What the key's due window is built from (past_temporal::since_due): its
    /// subscribers' earliest items and its first stored alpha, or `tuple`'s
    /// items alone (a beta insert changes no other subscriber).
    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState;
    /// The first stored alpha position.
    fn first_alpha(&self) -> Option<usize>;
}

/// The end of a run's reach, [0,b] and [0,*): its last witness or, when its
/// alpha run reaches further, the run's end.
fn run_end_0(s: &PastSat0) -> usize {
    s.tp.max(s.seq)
}

/// The same for [a,b] and [a,*).
fn run_end_a(s: &PastSatA) -> usize {
    s.current_tp.max(s.seq)
}

fn first_position(satisfactions: &PartialSequence) -> Option<usize> {
    satisfactions.satisfactions.first().map(|i| i.minimum_of())
}

/// The key's state from its subscribers' part `state`: the window, the hole
/// below the first run's lowest output and, for the whole key, the first
/// alpha and the hole below its run.
fn since_state(
    satisfactions: &PartialSequence,
    state: SinceDueState,
    whole_key: bool,
    window_end: Option<usize>,
    reads_ts: bool,
) -> SinceDueState {
    let first_alpha = if whole_key { first_position(satisfactions) } else { None };
    SinceDueState {
        window_end,
        reads_ts,
        out_breaker: state.first_out.and_then(|o| satisfactions.hole_at_or_below(o)),
        first_alpha,
        alpha_breaker: first_alpha.and_then(|a| a.checked_sub(1)),
        ..state
    }
}

/// A SINCE key over `interval`. `order_sensitive`: its verdicts go to a sink
/// that takes them in order (`Sink::order_sensitive`), and a [0,b] key visits
/// its subscribers in the map's order.
pub fn init_overlap_free_partial_since(
    interval: TimeInterval,
    order_sensitive: bool,
) -> Box<dyn OverlapFreePartialSequencesPast> {
    let is_infinite = interval.is_infinite();
    if interval.get_start() == 0 {
        if is_infinite {
            Box::new(BetaAlphaSequence0Inf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
            })
        } else {
            Box::new(BetaAlphaSequence0::new(interval, order_sensitive))
        }
    } else {
        if is_infinite {
            Box::new(BetaAlphaSequenceAInf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        } else {
            Box::new(BetaAlphaSequenceA {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                seq_ceiling: 0,
            })
        }
    }
}

pub struct BetaAlphaSequence0 {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval,
    // Agenda ceiling: at least every `seq` across every subscriber's
    // satisfactions. It only rises, and a ceiling too high stays safe
    // (clean_up never lowers it). Every writer of a subscriber `.seq` must
    // fold it into this ceiling and raise the subscriber's reach, or the
    // since agenda skips keys it must visit, the key skips subscribers it
    // must visit, and verdicts are missed.
    pub(crate) seq_ceiling: usize,
    /// Every subscriber, filed at its reach (`Reach`): a time update or an
    /// alpha insert visits only those whose runs it can select. None when the
    /// verdicts go to a sink that takes them in order: the walks then visit
    /// every subscriber in the map's order (`variant_0_b::visit_reaching`).
    pub(crate) reach: Option<KeyedStore<Valuation, Reach>>,
}

impl BetaAlphaSequence0 {
    /// An empty key; `order_sensitive` as for `init_overlap_free_partial_since`.
    pub(crate) fn new(interval: TimeInterval, order_sensitive: bool) -> Self {
        BetaAlphaSequence0 {
            satisfactions: PartialSequence::empty(),
            subscribers: HashMap::default(),
            interval,
            seq_ceiling: 0,
            // allocated with the first subscriber, as the subscribers' map
            reach: (!order_sensitive).then(|| KeyedStore::with_capacity(0, true)),
        }
    }
}

pub struct BetaAlphaSequence0Inf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
}

fn get_info_all_0(subs: &HashMap<Vec<Constant>, PastSats0>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, past)| {
        info.push((
            past.satisfactions.len(),
            past.min_tp.unwrap_or(0),
            past.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_0(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, PastSats0>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let past = &subs[&key];
    vec![(
        past.satisfactions.len(),
        past.min_tp.unwrap_or(0),
        past.max_tp.unwrap_or(0),
    )]
}

fn get_info_all_a(subs: &HashMap<Vec<Constant>, PastSatsA>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, past)| {
        info.push((
            past.satisfactions.len(),
            past.min_tp.unwrap_or(0),
            past.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_a(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, PastSatsA>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let past = &subs[&key];
    vec![(
        past.satisfactions.len(),
        past.min_tp.unwrap_or(0),
        past.max_tp.unwrap_or(0),
    )]
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0 {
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

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_0_b::clean_up(self, frontier_tp, obs_seq);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_min_tp(&mut self.subscribers)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_0(s, run_end_0));
        since_state(&self.satisfactions, state, tuple.is_none(), Some(self.interval.get_raw_end()), true)
    }

    fn first_alpha(&self) -> Option<usize> {
        first_position(&self.satisfactions)
    }
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0Inf {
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

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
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

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_min_tp(&mut self.subscribers)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_0(s, run_end_0));
        since_state(&self.satisfactions, state, tuple.is_none(), None, false)
    }

    fn first_alpha(&self) -> Option<usize> {
        first_position(&self.satisfactions)
    }
}

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
    // Agenda ceiling: at least every `seq` across every subscriber's
    // satisfactions and parked entries. It only rises, and a ceiling too
    // high stays safe. Every writer of a subscriber or parked `.seq` must
    // fold it into this ceiling, or the since agenda skips keys it must
    // visit and misses verdicts.
    pub(crate) seq_ceiling: usize,
}

pub struct BetaAlphaSequenceAInf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceA {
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
        self.satisfactions.suffix_anchors(lo, hi)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_a_b::clean_up(self, frontier_tp, obs_seq);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_a_min_tp(&mut self.subscribers)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_a(s, run_end_a));
        since_state(&self.satisfactions, state, tuple.is_none(), Some(self.interval.get_raw_end()), true)
    }

    fn first_alpha(&self) -> Option<usize> {
        first_position(&self.satisfactions)
    }
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceAInf {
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
        self.satisfactions.suffix_anchors(lo, hi)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_a_inf::clean_up(self, frontier_tp, obs_seq);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_a_min_tp(&mut self.subscribers)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_a(s, run_end_a));
        since_state(&self.satisfactions, state, tuple.is_none(), None, true)
    }

    fn first_alpha(&self) -> Option<usize> {
        first_position(&self.satisfactions)
    }
}

impl AgendaSlot for BetaAlphaSequence0 {
    fn slot(&self) -> Option<usize> {
        Some(since_band_edge(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.seq_ceiling,
        ))
    }
}

impl Banded for BetaAlphaSequence0 {
    fn band_reject(&self, lower: usize, _upper: usize) -> bool {
        since_band_rejects(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.seq_ceiling,
            lower,
        )
    }
}

impl AgendaSlot for BetaAlphaSequenceA {
    fn slot(&self) -> Option<usize> {
        Some(since_band_edge(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.seq_ceiling,
        ))
    }
}

impl Banded for BetaAlphaSequenceA {
    fn band_reject(&self, lower: usize, _upper: usize) -> bool {
        since_band_rejects(
            self.satisfactions.is_empty(),
            self.subscribers.is_empty(),
            self.seq_ceiling,
            lower,
        )
    }
}

unbanded!(BetaAlphaSequence0Inf, BetaAlphaSequenceAInf);

// Every SINCE key's subscriber runs are well-formed between operations; a
// run's `seq` is the end of its alpha stretch. A [0,b] key with a reach also
// files every subscriber at it.
impl CheckedRuns for BetaAlphaSequence0 {
    fn check(&self) {
        for s in self.subscribers.values() {
            s.check(Stretch::Kept);
        }
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        if let Some(reach) = &self.reach {
            variant_0_b::check_reach(reach, &self.subscribers);
        }
    }
}
impl_checked_subscribers!(BetaAlphaSequence0Inf, Stretch::Kept);
impl_checked_subscribers!(BetaAlphaSequenceA, Stretch::Kept);
impl_checked_subscribers!(BetaAlphaSequenceAInf, Stretch::Kept);
