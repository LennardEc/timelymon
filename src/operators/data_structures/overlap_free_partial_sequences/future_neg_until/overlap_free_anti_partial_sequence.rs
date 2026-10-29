use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::impl_checked_subscribers;
use crate::operators::data_structures::runs::range_insert::{first_time_point, insert_ranges, insert_subscriber_betas, PerPoint, SubscriberKey};
use crate::operators::data_structures::runs::record::{CheckedRuns, Stretch};
use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::until_due::{
    absence_trim, alpha_window, bounded_trim, bounded_window, bounded_window_reads, first_window_0,
    first_window_a, lowest, min_subscriber_tp, neg_until_item_window, presence_at_or_above, presences,
    retain_unsettled_0, retain_unsettled_a,
};
use crate::operators::due_clean::waiting;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{
    FutureSats0, FutureSatsA,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::state::agenda::AgendaSlot;
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::membership::{
    forget_alphas_below, tell_below_0, tell_below_a,
};
use crate::operators::framework::family::Holding;

/// A key of NOT UNTIL. Its slot (`AgendaSlot`) is the time point of its
/// earliest pending beta.
pub trait OverlapFreePartialSequencesFuture: AgendaSlot {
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
    /// `dead_below`: for a bounded interval, the first tp no verdict can reach
    /// any more (safe_cut_off at the cut); None for an unbounded one.
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        dead_below: Option<usize>,
    ) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
    /// The membership mode (`membership`): where the subscribers hold by the
    /// betas below `complete` (every one: `None`), told once; those betas
    /// leave the key.
    fn tell_below(&mut self, complete: Option<usize>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Holding)>;
    /// The membership mode: forgets the alphas no beta at or above `complete`
    /// reads.
    fn forget_alphas_below(&mut self, complete: usize) {
        forget_alphas_below(self.alphas(), complete);
    }

    /// The due window of the state a visit would remove first (see
    /// `until_due`): the earliest of the windows of each subscriber's first
    /// record (and first parked beta, where the rule drops those) and, for a
    /// bounded window, of the earliest stored presence; for an unbounded one
    /// also the stretch up to the first presence, which a visit trims. `None`
    /// when a bounded key holds nothing a new key would not hold.
    fn key_window(self: &mut Self, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// The window of subscriber `tuple`'s first item alone (see the UNTIL
    /// sequences' `subscriber_window`).
    fn subscriber_window(self: &mut Self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// The window to lower the key to after an alpha arrived at `tp`: a
    /// bounded key holds a new presence (read by the betas above it); an
    /// unbounded one can have records below it whose windows now end there.
    fn alpha_window(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// Earliest pending beta, or the low end of the evidence; it moves when a
    /// visit removed something.
    fn oldest_tp(self: &mut Self) -> Option<usize>;
    /// The clean-up rule at a due-window visit (run after the activation's
    /// sweep resolved the pending betas): every record and (bounded) parked
    /// beta whose own window `cut` covers goes, the absence evidence goes from
    /// below while its windows are covered (it then reads as alpha), and a
    /// bounded key goes when it holds no subscriber and every presence it
    /// stores is settled with its window: a new key, which reads absence
    /// everywhere, answers alike for every beta still to come. Each window is
    /// computed from the item's current state.
    fn clean_settled(self: &mut Self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp;
}

/// Bounded windows: drop the absence evidence from `low` on while its
/// windows `cut` covers; the new low end.
fn trim_evidence_bounded(
    evidence: &mut AntiPartialSequence,
    low: usize,
    cut: &SettledCut,
    b: usize,
    obs_seq: &mut ObservationSequence,
) -> usize {
    match bounded_trim(cut, low, b, obs_seq) {
        Some(bound) => {
            evidence.clean_up(bound);
            bound + 1
        }
        None => low,
    }
}

/// Unbounded windows: drop the absence evidence from `low` up to the last
/// presence of the settled stretch; the new low end.
fn trim_evidence_unbounded(
    evidence: &mut AntiPartialSequence,
    low: usize,
    cut: &SettledCut,
    boxed: bool,
    obs_seq: &mut ObservationSequence,
) -> usize {
    match absence_trim(cut, evidence, low, boxed, obs_seq) {
        Some(presence) => {
            evidence.clean_up(presence);
            presence + 1
        }
        None => low,
    }
}

/// Bounded windows: the window of the earliest stretch of stored presences.
fn first_presence_window(
    evidence: &AntiPartialSequence,
    low: usize,
    b: usize,
    obs_seq: &mut ObservationSequence,
) -> Option<DueWindow> {
    let (first, last) = *presences(evidence, low).first()?;
    Some(alpha_window(obs_seq, first, last, b))
}

/// Bounded windows: whether a key without subscribers can go: every stored
/// presence is settled with its window.
fn presences_settled(
    evidence: &AntiPartialSequence,
    low: usize,
    cut: &SettledCut,
    b: usize,
    obs_seq: &mut ObservationSequence,
) -> bool {
    presences(evidence, low)
        .into_iter()
        .all(|(first, last)| alpha_window(obs_seq, first, last, b).settled_in(cut))
}

/// Unbounded windows: the stretch a visit trims, from the evidence's low end
/// up to its first presence.
fn evidence_window(evidence: &AntiPartialSequence, low: usize) -> Option<DueWindow> {
    presence_at_or_above(evidence, low).map(|presence| DueWindow::new(low, presence))
}

pub struct NegativeBetaAlphaSequence0Inf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    /// Frontier-finality scan cursor: entries with tp below this were fully
    /// processed under final alpha data (see compute_beta_neg_0) and are
    /// skipped by the satisfaction scan. Lowered on beta inserts.
    pub(crate) scan_cursor: usize,
    /// The evidence below this time point was trimmed by a visit (it reads
    /// as alpha); every stored presence at or above it is a real one.
    pub(crate) evidence_low: usize,
}

pub struct NegativeBetaAlphaSequence0A {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval,
    /// See `NegativeBetaAlphaSequence0Inf::evidence_low`.
    pub(crate) evidence_low: usize,
}

pub struct NegativeBetaAlphaSequenceAB {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
    /// See `NegativeBetaAlphaSequence0Inf::evidence_low`.
    pub(crate) evidence_low: usize,
}

pub struct NegativeBetaAlphaSequenceAInf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
    /// See `NegativeBetaAlphaSequence0Inf::evidence_low`.
    pub(crate) evidence_low: usize,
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

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequence0A {
    fn key_window(self: &mut Self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        let mut window = first_presence_window(&self.satisfactions, self.evidence_low, b, obs_seq);
        for s in self.subscribers.values() {
            window = lowest(window, first_window_0(s, |_, first, last| bounded_window(obs_seq, first, last, b)));
        }
        window
    }

    fn subscriber_window(self: &mut Self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        first_window_0(self.subscribers.get(tuple)?, |_, first, last| bounded_window(obs_seq, first, last, b))
    }

    fn alpha_window(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        Some(alpha_window(obs_seq, tp, tp, self.interval.get_raw_end()))
    }

    fn oldest_tp(self: &mut Self) -> Option<usize> {
        min_subscriber_tp(&self.subscribers, |s| s.min_tp).or(Some(self.evidence_low))
    }

    fn clean_settled(self: &mut Self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let b = self.interval.get_raw_end();
        retain_unsettled_0(&mut self.subscribers, |_, first, last| {
            bounded_window(obs_seq, first, last, b).settled_in(cut)
        });
        self.evidence_low = trim_evidence_bounded(&mut self.satisfactions, self.evidence_low, cut, b, obs_seq);
        let out = if self.subscribers.is_empty() && presences_settled(&self.satisfactions, self.evidence_low, cut, b, obs_seq) {
            CleanUp::CleanUp
        } else {
            CleanUp::Keep
        };
        self.checked(out)
    }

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
        dead_below: Option<usize>,
    ) -> CleanUp {
        let out = variant_0_b::clean_up_0_b(self, frontier_tp, dead_below);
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

    fn tell_below(&mut self, complete: Option<usize>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Holding)> {
        let b = Some(self.interval.get_raw_end());
        tell_below_0(&mut self.subscribers, &self.satisfactions, b, complete, obs_seq)
    }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequence0Inf {
    fn key_window(self: &mut Self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let evidence = &self.satisfactions;
        let mut window = evidence_window(evidence, self.evidence_low);
        for s in self.subscribers.values() {
            window = lowest(
                window,
                first_window_0(s, |_, first, last| neg_until_item_window(false, evidence, first, last, obs_seq)),
            );
        }
        // Without a time bound the key is never removed: a beta arbitrarily far
        // ahead reads back to its last alpha.
        Some(window.unwrap_or_else(waiting))
    }

    fn subscriber_window(self: &mut Self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let evidence = &self.satisfactions;
        first_window_0(self.subscribers.get(tuple)?, |_, first, last| {
            neg_until_item_window(false, evidence, first, last, obs_seq)
        })
    }

    fn alpha_window(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        if self.slot().map_or(true, |min| min >= tp) {
            return None;
        }
        self.key_window(obs_seq)
    }

    fn oldest_tp(self: &mut Self) -> Option<usize> {
        min_subscriber_tp(&self.subscribers, |s| s.min_tp).or(Some(self.evidence_low))
    }

    fn clean_settled(self: &mut Self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let evidence = &self.satisfactions;
        retain_unsettled_0(&mut self.subscribers, |_, first, last| {
            neg_until_item_window(false, evidence, first, last, obs_seq).settled_in(cut)
        });
        self.evidence_low = trim_evidence_unbounded(&mut self.satisfactions, self.evidence_low, cut, false, obs_seq);
        self.checked(CleanUp::Keep)
    }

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
        dead_below: Option<usize>,
    ) -> CleanUp {
        let out = variant_0_inf::clean_up_0_inf(self, frontier_tp, dead_below);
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

    fn tell_below(&mut self, complete: Option<usize>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Holding)> {
        tell_below_0(&mut self.subscribers, &self.satisfactions, None, complete, obs_seq)
    }
}

fn inner_past_min_tp(subs: &HashMap<Vec<Constant>, FutureSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

// A NOT UNTIL key is filed at its earliest pending beta; a key with none
// emits nothing in the walk and stays out of the agenda.
impl AgendaSlot for NegativeBetaAlphaSequence0A {
    fn slot(&self) -> Option<usize> {
        inner_past_min_tp(&self.subscribers)
    }
}

impl AgendaSlot for NegativeBetaAlphaSequence0Inf {
    fn slot(&self) -> Option<usize> {
        inner_past_min_tp(&self.subscribers)
    }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequenceAInf {
    fn key_window(self: &mut Self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let evidence = &self.satisfactions;
        let mut window = evidence_window(evidence, self.evidence_low);
        for s in self.subscribers.values() {
            window = lowest(
                window,
                first_window_a(s, false, |_, first, last| neg_until_item_window(true, evidence, first, last, obs_seq)),
            );
        }
        // Never removed (see the [0,*) variant); a parked beta leaves only
        // through the walk, placed or once it can witness nothing
        // (`variant_a_inf::compute_beta`).
        Some(window.unwrap_or_else(waiting))
    }

    fn subscriber_window(self: &mut Self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let evidence = &self.satisfactions;
        first_window_a(self.subscribers.get(tuple)?, false, |_, first, last| {
            neg_until_item_window(true, evidence, first, last, obs_seq)
        })
    }

    fn alpha_window(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        if self.slot().map_or(true, |min| min >= tp) {
            return None;
        }
        self.key_window(obs_seq)
    }

    fn oldest_tp(self: &mut Self) -> Option<usize> {
        min_subscriber_tp(&self.subscribers, |s| s.min_tp).or(Some(self.evidence_low))
    }

    fn clean_settled(self: &mut Self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let evidence = &self.satisfactions;
        retain_unsettled_a(&mut self.subscribers, cut, obs_seq, None, |_, first, last, obs_seq| {
            neg_until_item_window(true, evidence, first, last, obs_seq)
        });
        self.evidence_low = trim_evidence_unbounded(&mut self.satisfactions, self.evidence_low, cut, true, obs_seq);
        self.checked(CleanUp::Keep)
    }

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
        dead_below: Option<usize>,
    ) -> CleanUp {
        let out = variant_a_inf::clean_up_a_inf(self, frontier_tp, dead_below);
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

    fn tell_below(&mut self, complete: Option<usize>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Holding)> {
        let a = self.interval.get_start();
        tell_below_a(&mut self.subscribers, &self.satisfactions, a, None, complete, obs_seq)
    }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequenceAB {
    fn key_window(self: &mut Self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        let mut window = first_presence_window(&self.satisfactions, self.evidence_low, b, obs_seq);
        for s in self.subscribers.values() {
            window = lowest(window, first_window_a(s, true, |_, first, last| bounded_window(obs_seq, first, last, b)));
        }
        window
    }

    fn subscriber_window(self: &mut Self, tuple: &Valuation, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        let b = self.interval.get_raw_end();
        first_window_a(self.subscribers.get(tuple)?, true, |_, first, last| bounded_window(obs_seq, first, last, b))
    }

    fn alpha_window(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        Some(alpha_window(obs_seq, tp, tp, self.interval.get_raw_end()))
    }

    fn oldest_tp(self: &mut Self) -> Option<usize> {
        min_subscriber_tp(&self.subscribers, |s| s.min_tp).or(Some(self.evidence_low))
    }

    fn clean_settled(self: &mut Self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> CleanUp {
        let b = self.interval.get_raw_end();
        // A parked beta still unresolved once its window is settled emits
        // nothing any more (the sweep ran under all of it), as behind the
        // settled prefix.
        retain_unsettled_a(&mut self.subscribers, cut, obs_seq, Some(&bounded_window_reads(b)), |_, first, last, obs_seq| {
            bounded_window(obs_seq, first, last, b)
        });
        self.evidence_low = trim_evidence_bounded(&mut self.satisfactions, self.evidence_low, cut, b, obs_seq);
        let out = if self.subscribers.is_empty() && presences_settled(&self.satisfactions, self.evidence_low, cut, b, obs_seq) {
            CleanUp::CleanUp
        } else {
            CleanUp::Keep
        };
        self.checked(out)
    }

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
        dead_below: Option<usize>,
    ) -> CleanUp {
        let out = variant_a_b::clean_up_a_b(self, frontier_tp, dead_below);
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

    fn tell_below(&mut self, complete: Option<usize>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Holding)> {
        let (a, b) = (self.interval.get_start(), Some(self.interval.get_raw_end()));
        tell_below_a(&mut self.subscribers, &self.satisfactions, a, b, complete, obs_seq)
    }
}

fn inner_past_a_min_tp(subs: &HashMap<Vec<Constant>, FutureSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

impl AgendaSlot for NegativeBetaAlphaSequenceAInf {
    fn slot(&self) -> Option<usize> {
        inner_past_a_min_tp(&self.subscribers)
    }
}

impl AgendaSlot for NegativeBetaAlphaSequenceAB {
    fn slot(&self) -> Option<usize> {
        inner_past_a_min_tp(&self.subscribers)
    }
}

pub fn init_overlap_free_future_neg_until(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.get_start() == 0 {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequence0Inf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                scan_cursor: 0,
                evidence_low: 0,
            })
        } else {
            Box::new(NegativeBetaAlphaSequence0A {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                evidence_low: 0,
            })
        }
    } else {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequenceAInf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                evidence_low: 0,
            })
        } else {
            Box::new(NegativeBetaAlphaSequenceAB {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
                evidence_low: 0,
            })
        }
    }
}

// Every NOT UNTIL key's subscriber runs are well-formed between operations;
// a run's `seq` carries no alpha stretch: the NOT-alpha runs are read from the key's evidence.
impl_checked_subscribers!(NegativeBetaAlphaSequence0Inf, Stretch::Unused);
impl_checked_subscribers!(NegativeBetaAlphaSequence0A, Stretch::Unused);
impl_checked_subscribers!(NegativeBetaAlphaSequenceAB, Stretch::Unused);
impl_checked_subscribers!(NegativeBetaAlphaSequenceAInf, Stretch::Unused);
