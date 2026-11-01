use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::impl_checked_subscribers;
use crate::operators::data_structures::runs::range_insert::{first_time_point, insert_ranges, insert_subscriber_betas, PerPoint, SubscriberKey};
use crate::operators::data_structures::runs::record::{CheckedRuns, Stretch};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{
    due_state_0, due_state_a, due_state_of, PastSats0, PastSatsA, SinceDueState,
};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;
use crate::progress::settled::SettledCut;
use crate::operators::past_temporal::past_operators::resolved_ts;
use crate::state::agenda::AgendaSlot;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::membership::{
    membership_0, membership_a, prune_0, prune_a, Membership,
};

/// A key of NOT SINCE. Its slot (`AgendaSlot`) is the time point of its
/// earliest pending beta.
pub trait OverlapFreePartialSequencesPast: AgendaSlot {
    fn compute_sats(
        self: &mut Self,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    /// The alphas the key knows. An alpha's insert takes its time point into
    /// them and changes nothing else (`insert_alpha`, `insert_alphas`).
    fn alphas(&mut self) -> &mut AntiPartialSequence;
    /// The alpha at `tp`, which goes into the key's alphas alone; it emits no
    /// position.
    fn insert_alpha(&mut self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        self.alphas().insert(tp);
        Vec::new()
    }
    /// The alphas of `ranges`, a range at a time
    /// (`AntiPartialSequence::insert_ranges`), which leaves the key as
    /// `insert_alpha` taking them one by one, ranges in order, does; the
    /// first of them, if any (`first_time_point`). An alpha's insert emits no
    /// position.
    fn insert_alphas(&mut self, ranges: &[TransmissionRange], _obs_seq: &mut ObservationSequence) -> Option<usize> {
        self.alphas().insert_ranges(ranges);
        first_time_point(ranges)
    }
    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>>;
    /// The betas of `ranges` for the subscriber `tuple`, inserted as
    /// `insert_beta` takes them, one by one, ranges in order
    /// (`insert_ranges`).
    fn insert_betas(
        &mut self,
        tuple: &Valuation,
        ranges: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_ranges(&mut PerPoint(|tp, obs: &mut ObservationSequence| self.insert_beta(tuple, tp, obs)), ranges, obs_seq)
    }
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp;
    /// The clean-up rule under a due window (past_temporal::since_due): as
    /// `clean_up` for the betas, but the alpha at or below the cut is forgotten
    /// instead of cut off (`alpha_clean_up`).
    fn clean_up_window(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    /// What the key's due window is built from (past_temporal::since_due): its
    /// subscribers' earliest items and its first alpha, or `tuple`'s items
    /// alone (a beta insert changes no other subscriber).
    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState;
    /// The first alpha the key knows.
    fn first_alpha(&self) -> Option<usize>;
    /// The membership mode (`membership`): where `tuple`'s subscriber holds,
    /// or every subscriber, from the records and parked betas as they are.
    fn membership(&mut self, tuple: Option<&Valuation>, obs_seq: &mut ObservationSequence) -> Membership;
    /// The membership mode: drops what no time point the sink still owes
    /// reads (`owed`, its owed set as a cut; `prune_0`, `prune_a`), and the
    /// alphas below `read_floor` that nothing left reads, and where it can
    /// next drop something.
    fn prune_membership(&mut self, owed: &SettledCut<'_>, read_floor: usize, obs_seq: &mut ObservationSequence) -> (CleanUp, Option<usize>);
    /// The membership mode keeps many keys alive, most with no alpha or few:
    /// the alphas give back what they hold beyond twice their length.
    fn compact_alphas(&mut self) {
        let alphas = &mut self.alphas().satisfactions;
        if alphas.capacity() > 2 * alphas.len() {
            alphas.shrink_to_fit();
        }
    }
    /// A window [a,*): the timestamp the key's output can open at at the
    /// earliest, while it has none running, every beta it holds is parked
    /// and the earliest one's timestamp is known (the later ones open no
    /// earlier). Until a timestamp reaches it, `compute_sats` places nothing.
    /// `None`: no such timestamp is known.
    fn opens_at(&self, _obs_seq: &mut ObservationSequence) -> Option<usize> {
        None
    }
    /// Test, debug and checks builds: the key `key`, out of the agenda while
    /// it waits for a timestamp (`opens_at`), emits nothing under `cut`, as a
    /// copy of it shows.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_waiting(&self, _key: &Valuation, _cut: &SettledCut, _obs_seq: &mut ObservationSequence) {}
}

/// The alpha half of the clean-up rule at `cut`, after the betas were drained:
/// `oldest` is the earliest beta left (usize::MAX for none), and the alpha
/// below it serves no stored beta. The prefix rule cuts the sequence there
/// (`trim_dead`), which suits a cut below which no beta can arrive any more,
/// and the key can go once no alpha above the cut is known. Under a due window
/// (`window`) a beta can still arrive at a live time point below the visited
/// stretch, so the alpha is forgotten instead (`forget_alpha_through`; the
/// window guarantees that no such beta reads it), and the key can go once it
/// knows no alpha at all.
pub(crate) fn alpha_clean_up(
    alpha: &mut AntiPartialSequence,
    oldest: usize,
    cut: usize,
    window: bool,
) -> CleanUp {
    if !window {
        alpha.trim_dead(oldest, cut);
        return if alpha.holds_no_alpha_above(cut) { CleanUp::CleanUp } else { CleanUp::Keep };
    }
    if oldest > 0 {
        alpha.forget_alpha_through((oldest - 1).min(cut));
    }
    if alpha.holds_no_alpha() {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

/// The end of a run's reach, [0,b] and [0,*): its last witness or its last
/// output, whichever is later.
fn run_end_0(s: &PastSat0) -> usize {
    s.tp.max(s.highest_out)
}

/// The same for [a,b] and [a,*).
fn run_end_a(s: &PastSatA) -> usize {
    s.current_tp.max(s.highest_out)
}

/// The key's state from its subscribers' part `state`: the window, the alpha
/// at or below the first run's lowest output and, for the whole key, the
/// first alpha.
fn neg_since_state(
    alpha: &AntiPartialSequence,
    state: SinceDueState,
    whole_key: bool,
    window_end: Option<usize>,
    reads_ts: bool,
) -> SinceDueState {
    SinceDueState {
        window_end,
        reads_ts,
        out_breaker: state.first_out.and_then(|o| alpha.alpha_at_or_below(o)),
        first_alpha: if whole_key { alpha.first_alpha() } else { None },
        alpha_breaker: None,
        ..state
    }
}

pub struct NegativeBetaAlphaSequence0Inf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    /// Frontier-finality scan cursor: entries with max(tp, highest_out)
    /// below this are permanently alpha-hole-capped (see compute_beta_neg_0)
    /// and skipped by the satisfaction scan. Lowered on beta inserts.
    pub(crate) scan_cursor: usize,
}

pub struct NegativeBetaAlphaSequence0A {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval,
}

pub struct NegativeBetaAlphaSequenceAB {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
}

pub struct NegativeBetaAlphaSequenceAInf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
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

pub fn init_overlap_free_partial_neg_since(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesPast> {
    if interval.get_start() == 0 {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequence0Inf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                scan_cursor: 0,
            })
        } else {
            Box::new(NegativeBetaAlphaSequence0A {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        }
    } else {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequenceAInf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        } else {
            Box::new(NegativeBetaAlphaSequenceAB {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        }
    }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0Inf {
    fn compute_sats(
        self: &mut Self,
        cut: &SettledCut,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_0_inf::compute_beta(self, cut);
        self.checked(out)
    }

    fn alphas(&mut self) -> &mut AntiPartialSequence {
        &mut self.satisfactions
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

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_0_inf::clean_up_0_inf(self, frontier_tp, false);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn clean_up_window(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_0_inf::clean_up_0_inf(self, frontier_tp, true);
        self.checked(out)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_0(s, run_end_0));
        neg_since_state(&self.satisfactions, state, tuple.is_none(), None, false)
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.first_alpha()
    }

    fn membership(&mut self, tuple: Option<&Valuation>, obs_seq: &mut ObservationSequence) -> Membership {
        membership_0(&self.subscribers, &self.satisfactions, None, tuple, obs_seq)
    }

    fn prune_membership(&mut self, owed: &SettledCut<'_>, read_floor: usize, obs_seq: &mut ObservationSequence) -> (CleanUp, Option<usize>) {
        prune_0(&mut self.subscribers, &mut self.satisfactions, None, owed, read_floor, obs_seq)
    }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0A {
    fn compute_sats(
        self: &mut Self,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_0_b::compute_beta(self, cut, obs_seq);
        self.checked(out)
    }

    fn alphas(&mut self) -> &mut AntiPartialSequence {
        &mut self.satisfactions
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

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_0_b::clean_up_0_b(self, frontier_tp, obs_seq, false);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn clean_up_window(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_0_b::clean_up_0_b(self, frontier_tp, obs_seq, true);
        self.checked(out)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_0(s, run_end_0));
        neg_since_state(&self.satisfactions, state, tuple.is_none(), Some(self.interval.get_raw_end()), true)
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.first_alpha()
    }

    fn membership(&mut self, tuple: Option<&Valuation>, obs_seq: &mut ObservationSequence) -> Membership {
        let b = Some(self.interval.get_raw_end());
        membership_0(&self.subscribers, &self.satisfactions, b, tuple, obs_seq)
    }

    fn prune_membership(&mut self, owed: &SettledCut<'_>, read_floor: usize, obs_seq: &mut ObservationSequence) -> (CleanUp, Option<usize>) {
        let b = Some(self.interval.get_raw_end());
        prune_0(&mut self.subscribers, &mut self.satisfactions, b, owed, read_floor, obs_seq)
    }
}

fn inner_past_min_tp(subs: &HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

// A NOT SINCE key is filed at its earliest pending beta; a key with none
// emits nothing in the walk and stays out of the agenda.
impl AgendaSlot for NegativeBetaAlphaSequence0Inf {
    fn slot(&self) -> Option<usize> {
        inner_past_min_tp(&self.subscribers)
    }
}

impl AgendaSlot for NegativeBetaAlphaSequence0A {
    fn slot(&self) -> Option<usize> {
        inner_past_min_tp(&self.subscribers)
    }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAB {
    fn compute_sats(
        self: &mut Self,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_a_b::compute_beta(self, cut, obs_seq);
        self.checked(out)
    }

    fn alphas(&mut self) -> &mut AntiPartialSequence {
        &mut self.satisfactions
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

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_a_b::clean_up_a_b(self, frontier_tp, obs_seq, false);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn clean_up_window(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_a_b::clean_up_a_b(self, frontier_tp, obs_seq, true);
        self.checked(out)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_a(s, run_end_a));
        neg_since_state(&self.satisfactions, state, tuple.is_none(), Some(self.interval.get_raw_end()), true)
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.first_alpha()
    }

    fn membership(&mut self, tuple: Option<&Valuation>, obs_seq: &mut ObservationSequence) -> Membership {
        let (a, b) = (self.interval.get_start(), Some(self.interval.get_raw_end()));
        membership_a(&self.subscribers, &self.satisfactions, a, b, tuple, obs_seq)
    }

    fn prune_membership(&mut self, owed: &SettledCut<'_>, read_floor: usize, obs_seq: &mut ObservationSequence) -> (CleanUp, Option<usize>) {
        let (a, b) = (self.interval.get_start(), Some(self.interval.get_raw_end()));
        prune_a(&mut self.subscribers, &mut self.satisfactions, a, b, owed, read_floor, obs_seq)
    }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAInf {
    fn compute_sats(
        self: &mut Self,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = variant_a_inf::compute_beta(self, cut, obs_seq);
        self.checked(out)
    }

    fn alphas(&mut self) -> &mut AntiPartialSequence {
        &mut self.satisfactions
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

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_a_inf::clean_up_a_inf(self, frontier_tp, obs_seq, false);
        self.checked(out)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn clean_up_window(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let out = variant_a_inf::clean_up_a_inf(self, frontier_tp, obs_seq, true);
        self.checked(out)
    }

    fn due_state(&self, tuple: Option<&Valuation>) -> SinceDueState {
        let state = due_state_of(&self.subscribers, tuple, |s| due_state_a(s, run_end_a));
        neg_since_state(&self.satisfactions, state, tuple.is_none(), None, true)
    }

    fn first_alpha(&self) -> Option<usize> {
        self.satisfactions.first_alpha()
    }

    fn membership(&mut self, tuple: Option<&Valuation>, obs_seq: &mut ObservationSequence) -> Membership {
        membership_a(&self.subscribers, &self.satisfactions, self.interval.get_start(), None, tuple, obs_seq)
    }

    fn prune_membership(&mut self, owed: &SettledCut<'_>, read_floor: usize, obs_seq: &mut ObservationSequence) -> (CleanUp, Option<usize>) {
        let a = self.interval.get_start();
        prune_a(&mut self.subscribers, &mut self.satisfactions, a, None, owed, read_floor, obs_seq)
    }

    fn opens_at(&self, obs_seq: &mut ObservationSequence) -> Option<usize> {
        let mut first: Option<usize> = None;
        for sats in self.subscribers.values() {
            if !sats.satisfactions.is_empty() {
                return None;
            }
            first = first.into_iter().chain(sats.parked.first().map(|(tp, _)| tp)).min();
        }
        resolved_ts(obs_seq, first?)?.checked_add(self.interval.get_start())
    }

    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_waiting(&self, key: &Valuation, cut: &SettledCut, obs_seq: &mut ObservationSequence) {
        let mut copy = NegativeBetaAlphaSequenceAInf {
            satisfactions: self.satisfactions.clone(),
            subscribers: self.subscribers.clone(),
            interval: self.interval,
        };
        let missed: Vec<_> = variant_a_inf::compute_beta(&mut copy, cut, obs_seq).into_iter().filter(|(_, v)| !v.is_empty()).collect();
        assert!(missed.is_empty(), "NOT SINCE [a,*): the key {key:?}, waiting out of the agenda, has verdicts {missed:?}");
    }
}

fn inner_past_a_min_tp(subs: &HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

impl AgendaSlot for NegativeBetaAlphaSequenceAB {
    fn slot(&self) -> Option<usize> {
        inner_past_a_min_tp(&self.subscribers)
    }
}

impl AgendaSlot for NegativeBetaAlphaSequenceAInf {
    fn slot(&self) -> Option<usize> {
        inner_past_a_min_tp(&self.subscribers)
    }
}

// Every NOT SINCE key's subscriber runs are well-formed between operations;
// a run's `seq` carries no alpha stretch: the NOT-alpha runs are read from the key's evidence.
impl_checked_subscribers!(NegativeBetaAlphaSequence0Inf, Stretch::Unused);
impl_checked_subscribers!(NegativeBetaAlphaSequence0A, Stretch::Unused);
impl_checked_subscribers!(NegativeBetaAlphaSequenceAB, Stretch::Unused);
impl_checked_subscribers!(NegativeBetaAlphaSequenceAInf, Stretch::Unused);
