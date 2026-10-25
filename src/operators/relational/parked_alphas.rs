//! The keys of an anti-join with parked alphas, by their parked intervals
//! (`ParkIndex`), so that an advance of the beta side visits only the keys it
//! can release: the index, the scratch of a release, and what the beta side
//! had settled at the last advance (`prev_settled` on the set path, the scalar
//! `beta_frontier` on the prefix path). Both equal-attribute and keyed
//! anti-joins hold one; `HasAlpha` reads the alpha half of their stores' entries.
//! The index files the key its store shares (`SharedKey`), not a copy.

use std::rc::Rc;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::run::{Run, RunSet};
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta,
};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{
    AllElapsed, ElapsedUpTo, NoneElapsed,
};
use crate::operators::relational::park_index::{released_ranges, released_upto, ParkIndex};
#[cfg(any(test, debug_assertions, feature = "checks"))]
use crate::operators::relational::relational_operators::collect_parked;
use crate::operators::relational::relational_operators::new_frontier;
use crate::types::{Intervals, TDataTime, TransmissionRange, Valuation};

/// A key of an anti-join's alpha store, shared by the store and its park
/// index; it hashes and compares as the key does.
pub(crate) type SharedKey = Rc<Valuation>;

/// The alpha half of an anti-join's store entry.
pub(crate) trait HasAlpha {
    fn alpha(&self) -> &dyn AntiSatisfactionSequenceAlpha;
    fn alpha_mut(&mut self) -> &mut Box<dyn AntiSatisfactionSequenceAlpha>;
}

/// The keyed anti-join keeps its alphas apart from its betas.
impl HasAlpha for Box<dyn AntiSatisfactionSequenceAlpha> {
    fn alpha(&self) -> &dyn AntiSatisfactionSequenceAlpha {
        &**self
    }
    fn alpha_mut(&mut self) -> &mut Box<dyn AntiSatisfactionSequenceAlpha> {
        self
    }
}

/// The equal-attribute anti-join keeps both halves of a key together.
impl HasAlpha for (Box<dyn AntiSatisfactionSequenceAlpha>, Box<dyn AntiSatisfactionSequenceBeta>) {
    fn alpha(&self) -> &dyn AntiSatisfactionSequenceAlpha {
        &*self.0
    }
    fn alpha_mut(&mut self) -> &mut Box<dyn AntiSatisfactionSequenceAlpha> {
        &mut self.0
    }
}

/// An anti-join's parked alphas (module doc).
pub(crate) struct ParkedAlphas {
    index: ParkIndex<SharedKey>,
    ranges: Vec<(usize, usize)>,
    taken: Vec<SharedKey>,
    visits: Vec<(SharedKey, usize, usize)>,
    /// Release against the beta side's settled set, not its scalar prefix.
    set_release: bool,
    prev_settled: Vec<Intervals>,
    beta_frontier: BetaFrontierInfo<'static>,
}

impl ParkedAlphas {
    pub(crate) fn new(set_release: bool) -> Self {
        Self {
            index: ParkIndex::new(),
            ranges: Vec::new(),
            taken: Vec::new(),
            visits: Vec::new(),
            set_release,
            prev_settled: Vec::new(),
            beta_frontier: NoneElapsed,
        }
    }

    /// What the beta side has settled for a release: its settled set
    /// `settled_set` on the set path, its frontier at the last advance on the
    /// prefix path.
    pub(crate) fn release_info<'a>(&self, settled_set: &'a [Intervals]) -> BetaFrontierInfo<'a> {
        if self.set_release {
            BetaFrontierInfo::Elapsed(settled_set)
        } else {
            self.beta_frontier
        }
    }

    /// File `key` after an insert of alphas spanning `[lo, hi]` (`file_inserted`).
    pub(crate) fn file_inserted(
        &mut self,
        key: &SharedKey,
        alpha: &dyn AntiSatisfactionSequenceAlpha,
        lo: usize,
        hi: usize,
        beta_frontier: BetaFrontierInfo,
    ) {
        file_inserted(&mut self.index, key, alpha, lo, hi, beta_frontier);
    }

    /// Did the beta side advance since the last activation (`advance_beta`)?
    pub(crate) fn advance(&mut self, settled_set: &[Intervals], scalar: Option<TDataTime>) -> bool {
        advance_beta(self.set_release, settled_set, &mut self.prev_settled, &mut self.beta_frontier, scalar, &mut self.ranges)
    }

    /// Release the parked alphas the last advance reaches (`release_parked`).
    pub(crate) fn release<V: HasAlpha>(
        &mut self,
        settled_set: &[Intervals],
        store: &mut HashMap<SharedKey, V>,
        emit: impl FnMut(SharedKey, &mut V, Vec<TransmissionRange>),
    ) {
        let beta_frontier = if self.set_release { BetaFrontierInfo::Elapsed(settled_set) } else { self.beta_frontier };
        release_parked(&mut self.index, &self.ranges, &mut self.taken, &mut self.visits, store, beta_frontier, emit);
    }

    #[cfg(test)]
    pub(crate) fn index(&self) -> &ParkIndex<SharedKey> {
        &self.index
    }

    #[cfg(test)]
    pub(crate) fn ranges(&self) -> &[(usize, usize)] {
        &self.ranges
    }

    #[cfg(test)]
    pub(crate) fn prev_settled(&self) -> &[Intervals] {
        &self.prev_settled
    }

    #[cfg(test)]
    pub(crate) fn beta_frontier(&self) -> BetaFrontierInfo<'static> {
        self.beta_frontier
    }

    /// The time points the operator holds parked alphas at that it owes
    /// (`parked_time_points`).
    pub(crate) fn parked_time_points<V: HasAlpha>(&self, store: &HashMap<SharedKey, V>, out: &mut RunSet) {
        parked_time_points(self.set_release, &self.index, store, out);
    }
}

/// The time points an off-cycle anti-join holds parked alphas at that the
/// complement of its inputs' settled set would give up, written into `out`
/// (emptied first) for `relational_owed`. `store` holds each key's alpha
/// half, which `alpha_of` reads.
///
/// The prefix release (`set_release` false: a negated side that is not
/// covering) releases an alpha only once the negated side's floor passes its
/// time point, so it holds alphas above a live stretch of the negated side at
/// time points both inputs have settled: every parked stretch counts, as the
/// park index keeps them (`ParkIndex::parked_points`), with no walk over every
/// key. The release against the settled set releases an alpha in the
/// activation the negated side settles its time point, so the alphas it holds
/// parked lie where that side is live, which the complement owes already;
/// only an insert that left a settled time point parked holds one there,
/// until the next change visits it (`ParkIndex::revisits`), so only those
/// count.
fn parked_time_points<V: HasAlpha>(
    set_release: bool,
    parked: &ParkIndex<SharedKey>,
    store: &HashMap<SharedKey, V>,
    out: &mut RunSet,
) {
    if !set_release {
        out.clone_from(parked.parked_points());
        // Test, debug and checks builds: the index keeps every parked time point.
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            let mut all = RunSet::new();
            collect_parked(store.values().map(HasAlpha::alpha), usize::MAX, &mut all);
            assert!(all.is_subset_of(out), "the park index lost parked time points: {all:?} parked, {out:?} kept");
        }
        return;
    }
    out.clear();
    for (key, lo, hi) in parked.revisits() {
        let Some(entry) = store.get(key) else {
            continue;
        };
        for interval in parked_reaching(entry.alpha(), *lo, *hi) {
            out.insert(Run::new(interval.minimum_of(), interval.maximum_of()));
        }
    }
}

/// The parked intervals of `alpha` reaching into `[lo, hi]`: disjoint and in
/// order, so a suffix of those that start at or below `hi`, from the last.
fn parked_reaching(alpha: &dyn AntiSatisfactionSequenceAlpha, lo: usize, hi: usize) -> impl Iterator<Item = &Intervals> {
    alpha.parked_starting_in(0, hi).iter().rev().take_while(move |i| i.maximum_of() >= lo)
}

/// File `key` after an insert of alphas spanning `[lo, hi]` against the beta
/// side's settled part `beta_frontier`: under its parked intervals that start
/// in the span, which covers every interval the insert started. (An interval
/// it merged a range into from above keeps its start and its entry. One its
/// own unpark cut starts right after a settled run: a region settled since the
/// last advance, which that advance visits and files again, or a time point an
/// earlier insert left parked, whose revisit files it again.)
///
/// Or for a visit at the next advance, if the insert left a settled time point
/// parked (the prefix path can, as `split_ranges_at` cuts at one bound). The
/// visit files the key under what stays parked in the span, so it is not
/// filed now: an entry at a time point settled before the advance would never
/// be taken.
///
/// Under the prefix release the index also notes where the insert left the
/// key parked (`ParkIndex::parked_points`).
fn file_inserted(
    parked: &mut ParkIndex<SharedKey>,
    key: &SharedKey,
    alpha: &dyn AntiSatisfactionSequenceAlpha,
    lo: usize,
    hi: usize,
    beta_frontier: BetaFrontierInfo,
) {
    if !matches!(beta_frontier, BetaFrontierInfo::Elapsed(_)) {
        for interval in parked_reaching(alpha, lo, hi) {
            parked.note_parked(interval.minimum_of(), interval.maximum_of());
        }
    }
    if parks_settled(alpha, lo, hi, beta_frontier) {
        parked.revisit(key.clone(), lo, hi);
    } else {
        file_parked(parked, key, alpha, lo, hi);
    }
}

/// Does `alpha` keep a time point of `[lo, hi]` parked that `beta_frontier`
/// has settled?
fn parks_settled(
    alpha: &dyn AntiSatisfactionSequenceAlpha,
    lo: usize,
    hi: usize,
    beta_frontier: BetaFrontierInfo,
) -> bool {
    parked_reaching(alpha, lo, hi).any(|i| {
        let (a, b) = (i.minimum_of().max(lo), i.maximum_of().min(hi));
        match beta_frontier {
            AllElapsed => true,
            NoneElapsed => false,
            ElapsedUpTo(upto) => a <= upto,
            BetaFrontierInfo::Elapsed(settled) => {
                let k = settled.partition_point(|s| s.maximum_of() < a);
                k < settled.len() && settled[k].minimum_of() <= b
            }
        }
    })
}

/// File `key` in the park index under each of its parked intervals that
/// starts in `[lo, hi]`.
fn file_parked(
    parked: &mut ParkIndex<SharedKey>,
    key: &SharedKey,
    alpha: &dyn AntiSatisfactionSequenceAlpha,
    lo: usize,
    hi: usize,
) {
    for interval in alpha.parked_starting_in(lo, hi) {
        parked.file(interval.minimum_of(), key.clone());
    }
}

/// Did the beta side advance since the last activation? On the set path the
/// settled set changed (`prev_settled` follows it), on the prefix path the
/// scalar frontier advanced (`beta_frontier` follows it). `ranges` gets the
/// ranges of parked positions the advance can release.
fn advance_beta(
    set_release: bool,
    settled_set: &[Intervals],
    prev_settled: &mut Vec<Intervals>,
    beta_frontier: &mut BetaFrontierInfo<'static>,
    scalar: Option<TDataTime>,
    ranges: &mut Vec<(usize, usize)>,
) -> bool {
    ranges.clear();
    if set_release {
        if settled_set == prev_settled.as_slice() {
            return false;
        }
        released_ranges(prev_settled, settled_set, ranges);
        *prev_settled = settled_set.to_vec();
        true
    } else {
        if !new_frontier(beta_frontier, scalar) {
            return false;
        }
        if let Some(upto) = released_upto(*beta_frontier) {
            ranges.push((0, upto.unwrap_or(usize::MAX)));
        }
        true
    }
}

/// Release the parked alphas an advance of the beta side reaches: the keys
/// filed in `ranges` (from `advance_beta`), each once per range, and the keys
/// kept for a revisit are unparked against `beta_frontier`; every other key
/// has nothing parked that the advance settled, and the walk over every key
/// released nothing for it either. A visited key is filed again under its
/// parked intervals that start in the range (or the revisited span) or right
/// above it, where a settled region that cut an interval makes it start anew.
/// `emit` gets each key the unpark released anything for, with its store
/// entry and the released ranges. `taken` and `visits` are scratch.
fn release_parked<V: HasAlpha>(
    parked: &mut ParkIndex<SharedKey>,
    ranges: &[(usize, usize)],
    taken: &mut Vec<SharedKey>,
    visits: &mut Vec<(SharedKey, usize, usize)>,
    store: &mut HashMap<SharedKey, V>,
    beta_frontier: BetaFrontierInfo,
    mut emit: impl FnMut(SharedKey, &mut V, Vec<TransmissionRange>),
) {
    for &(lo, hi) in ranges {
        parked.take_range(lo, hi, taken);
        // a key filed under several of its intervals comes out once
        taken.sort_unstable();
        taken.dedup();
        visits.extend(taken.drain(..).map(|key| (key, lo, hi)));
        // the prefix release takes every alpha parked up to `hi` (its one range starts at 0)
        if !matches!(beta_frontier, BetaFrontierInfo::Elapsed(_)) {
            parked.release_upto(hi);
        }
    }
    parked.take_revisits(visits);
    for (key, lo, hi) in visits.drain(..) {
        // a stale entry of a key the clean-up removed
        let Some(entry) = store.get_mut(&key) else {
            continue;
        };
        let alpha = entry.alpha_mut();
        let tmp_res = alpha.unpark_stashed_alphas(beta_frontier);
        file_parked(parked, &key, &**alpha, lo, hi.saturating_add(1));
        if !tmp_res.is_empty() {
            emit(key, entry, tmp_res);
        }
    }
}
