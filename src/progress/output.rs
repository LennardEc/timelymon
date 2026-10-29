//! What an operator has computed and not yet sent ([`OutputStage`]), and how
//! it sends it: split by the elements of the capability set it holds, as one
//! batch under one capability, or at once without staging.
//!
//! An operator stages its verdicts by valuation during an activation and
//! sends them at the points its rules fix. A send under the capability set
//! stamps each part with the cover of the time points it carries, so the
//! stamp covers the payload; a scalar send stamps its batch with what the
//! operator mints for the lowest time point in it.

use crate::building_blocks::fast_hash::FastMap;
use crate::types::{cover_target, range_to_transmission_range, TDataTime, TransmissionRange, TransmissionType, Valuation};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use timely::dataflow::operators::{Capability, CapabilitySet};

/// Debug and checks builds refuse an emission that relabels a verdict or
/// drops one: a batch in the waiver bucket of a partitioned send, a bucket
/// nothing can carry, a single cover clamped up to the lowest open element,
/// a min stamp clamped up to the held capability's floor
/// (`types::min_stamp_clamped`), and a staged batch cleared for want of a
/// capability. A relabelled batch's stamp no longer covers its time points,
/// and a dropped one is a lost verdict. Release builds relabel and drop as
/// before, and count each relabelled batch ([`count_relabel`]);
/// `TIMELYMON_COVERPROBE` reports each relabel and drop of a send.
pub(crate) const EMISSION_CHECKS: bool = cfg!(any(debug_assertions, feature = "checks"));

/// The batches of verdicts this process sent relabelled: release builds send
/// them, and the binary warns once at the end of a run when there were any
/// ([`relabel_warning`]).
static RELABELLED: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
thread_local! {
    /// The relabelled batches counted on this thread: tests relabel in
    /// parallel, so a test pins the count of its own sends here.
    static RELABELLED_HERE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A batch of verdicts goes out relabelled: under a stamp above some of its
/// time points.
pub(crate) fn count_relabel() {
    RELABELLED.fetch_add(1, Ordering::Relaxed);
    #[cfg(test)]
    RELABELLED_HERE.with(|n| n.set(n.get() + 1));
}

/// The warning for the batches of verdicts this process sent relabelled, to
/// print once at the end of a run; `None` when there were none.
pub fn relabel_warning() -> Option<String> {
    let n = RELABELLED.load(Ordering::Relaxed);
    (n > 0).then(|| {
        format!(
            "warning: {n} batch(es) of verdicts went out under a stamp above their own time points (relabelled): \
             such a verdict can follow the SETTLED line that covers it. A checks build (--features checks) refuses this"
        )
    })
}

/// What an operator has computed and not yet sent, by valuation.
///
/// Each staged list is sorted by start, and a range that starts at most one
/// past the end of the range before it is joined to it, spelled as
/// `TransmissionRange::set_range` spells it; only `push_point_unmerged`
/// leaves a list unsorted, until `coalesce_all`. A push with no range stages
/// nothing and inserts no key. The map is drained in place and never
/// rebuilt, so its layout, and with it the order in which a flush sends,
/// follows from what was staged since the stage was made, as a map's did:
/// an operator keeps its stage as long as it kept its map, for its lifetime
/// or for one release. A clone has the same layout.
#[derive(Clone, Debug, Default)]
pub struct OutputStage {
    staged: FastMap<Valuation, Vec<TransmissionRange>>,
    /// A batch sent whole, reused.
    batch: Vec<TransmissionType>,
    /// The buffers of a send split by the capability set, reused.
    scratch: Partition,
}

impl OutputStage {
    /// A stage whose map has room for `n` valuations before it grows.
    /// `Default` gives one with no room, which allocates nothing until the
    /// first push.
    pub fn with_capacity(n: usize) -> Self {
        OutputStage { staged: FastMap::with_capacity_and_hasher(n, Default::default()), ..Default::default() }
    }

    /// Stages `tuple` at the time points of `vals`; an empty or reversed
    /// range holds none.
    pub fn push_ranges(&mut self, tuple: Valuation, vals: Vec<Range<usize>>) {
        let ranges = vals.into_iter().filter_map(range_to_transmission_range).collect();
        self.push_transmission(tuple, ranges);
    }

    /// Stages `tuple` at `ranges`, merged into what is staged for it.
    pub fn push_transmission(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>) {
        if ranges.is_empty() {
            return;
        }
        merge_new_ranges(self.staged.entry(tuple).or_insert_with(Vec::new), ranges);
    }

    /// Stages `tuple` at `tp` at the end of its list, unmerged: the cross
    /// product stages its time points one by one and sorts and joins them
    /// all at once (`coalesce_all`) before it sends.
    pub fn push_point_unmerged(&mut self, tuple: Valuation, tp: usize) {
        self.staged.entry(tuple).or_insert_with(Vec::new).push(TransmissionRange::Single(tp));
    }

    /// Sorts every staged list by start and joins its ranges.
    pub fn coalesce_all(&mut self) {
        for ranges in self.staged.values_mut() {
            sort_and_merge(ranges);
        }
    }

    /// Keeps the valuations for which `f` holds; `f` may cut their ranges.
    pub fn retain(&mut self, f: impl FnMut(&Valuation, &mut Vec<TransmissionRange>) -> bool) {
        self.staged.retain(f);
    }

    pub fn is_empty(&self) -> bool {
        self.staged.is_empty()
    }

    /// The lowest staged time point: the lowest first time point of a list.
    pub fn lowest(&self) -> Option<usize> {
        self.staged.values().map(|ranges| ranges[0].start()).min()
    }

    /// The highest staged time point.
    pub fn highest(&self) -> Option<usize> {
        self.staged.values().flatten().map(TransmissionRange::end).max()
    }

    /// Drops everything staged: what a scalar send does with a batch it has
    /// no capability for. Debug and checks builds refuse to drop a staged
    /// verdict so ([`EMISSION_CHECKS`]); a clear of nothing is no drop.
    pub fn clear(&mut self) {
        if !self.staged.is_empty() && crate::core::diag::diag().cover_probe {
            eprintln!(
                "[DROPPED] scalar send of {} staged valuation(s) from time point {:?}: no capability",
                self.staged.len(),
                self.lowest()
            );
        }
        if EMISSION_CHECKS {
            assert!(
                self.staged.is_empty(),
                "a scalar send dropped {} staged valuation(s), the lowest time point {:?}, with no capability to send them under",
                self.staged.len(),
                self.lowest()
            );
        }
        self.staged.clear();
    }

    /// Takes everything staged, in the order of the map.
    pub fn drain(&mut self) -> impl Iterator<Item = TransmissionType> + '_ {
        self.staged.drain()
    }

    /// Sends everything staged under `caps`, split by the set's elements: the
    /// time points under an element go in one bucket, given to `give` with
    /// the capability for the cover of what it carries; those under none go
    /// in the waiver bucket, the last, clamped up under the lowest open
    /// element (`types::cover_target`), or dropped where there is none; debug
    /// and checks builds refuse both ([`EMISSION_CHECKS`]). The buckets go in
    /// the order of the elements' bounds, and inside a bucket the valuations
    /// keep the order of the stage.
    pub fn flush_partitioned(
        &mut self,
        caps: &CapabilitySet<TDataTime>,
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        if self.staged.is_empty() {
            return;
        }
        self.scratch.split(caps.iter().filter_map(|c| c.time().bounds()), self.staged.drain());
        self.scratch.send(caps, &mut give);
    }

    /// Sends everything staged as one batch, stamped with the cover of its
    /// lowest and its highest time point, or clamped up under the lowest open
    /// element where no element reaches it (`types::cover_target`), which
    /// debug and checks builds refuse ([`EMISSION_CHECKS`]). False when
    /// nothing in `caps` can carry the batch: it is dropped, and the caller
    /// decides what that means. Nothing staged is nothing to drop.
    pub fn flush_single_cover(
        &mut self,
        caps: &CapabilitySet<TDataTime>,
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) -> bool {
        let (Some(lo), Some(hi)) = (self.lowest(), self.highest()) else {
            return true;
        };
        self.batch.extend(self.staged.drain());
        let target = cover_target(caps.iter().filter_map(|c| c.time().bounds()), lo, hi);
        let relabels = target.as_ref().is_some_and(|target| !target.bounds().is_some_and(|(from, _)| from == lo));
        if let (true, true, Some(target)) = (EMISSION_CHECKS, relabels, &target) {
            panic!(
                "single-cover emission relabels [{lo},{hi}] up to {target:?}: caps={:?}",
                caps.iter().map(|c| c.time()).collect::<Vec<_>>()
            );
        }
        let cap = target.and_then(|target| caps.try_delayed(&target));
        if let Some(cap) = &cap {
            if relabels {
                count_relabel();
            }
            give(cap, &mut self.batch);
        } else if crate::core::diag::diag().cover_probe {
            eprintln!(
                "[DROPPED] single cover [{lo},{hi}] caps={:?}",
                caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>()
            );
        }
        self.batch.clear();
        cap.is_some()
    }

    /// Sends everything staged as one batch, stamped with the capability
    /// `mint` gives for its lowest time point. The caller chooses the stamp:
    /// clamped up to a held capability's floor (`types::min_stamp_clamped`),
    /// exactly at the time point, or from an input's capability. Nothing
    /// staged, nothing minted.
    pub fn flush_scalar(
        &mut self,
        mint: impl FnOnce(usize) -> Capability<TDataTime>,
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        let Some(lowest) = self.lowest() else {
            return;
        };
        self.batch.extend(self.staged.drain());
        give(&mint(lowest), &mut self.batch);
        self.batch.clear();
    }

    /// Sends `batch` now under `caps`, split as `flush_partitioned` splits,
    /// without staging it: its ranges are not merged, so what is computed
    /// per tuple goes out as computed. What is staged stays staged.
    pub fn send_now(
        &mut self,
        caps: &CapabilitySet<TDataTime>,
        batch: impl IntoIterator<Item = TransmissionType>,
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        self.scratch.split(caps.iter().filter_map(|c| c.time().bounds()), batch);
        self.scratch.send(caps, &mut give);
    }
}

/// Appends `range` to `out`, or joins it to the last range of `out` when it
/// starts at most one past that range's end.
fn push_merged(out: &mut Vec<TransmissionRange>, range: TransmissionRange) {
    if let Some(last) = out.last_mut() {
        if range.start() <= last.end() + 1 {
            let new_end = last.end().max(range.end());
            last.set_range(last.start(), new_end);
            return;
        }
    }
    out.push(range);
}

/// Merges a small batch of new ranges into a sorted list whose ranges are
/// joined, which it stays. Linear in both, unlike sorting the whole list
/// again on every push.
fn merge_new_ranges(existing: &mut Vec<TransmissionRange>, mut new_ranges: Vec<TransmissionRange>) {
    new_ranges.sort_unstable_by_key(|r| r.start());
    let old = std::mem::take(existing);
    existing.reserve(old.len() + new_ranges.len());

    let mut it_old = old.into_iter().peekable();
    let mut it_new = new_ranges.into_iter().peekable();
    loop {
        let take_old = match (it_old.peek(), it_new.peek()) {
            (Some(a), Some(b)) => a.start() <= b.start(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        let range = if take_old { it_old.next().unwrap() } else { it_new.next().unwrap() };
        push_merged(existing, range);
    }
}

/// Sorts `ranges` by start and joins them.
fn sort_and_merge(ranges: &mut Vec<TransmissionRange>) {
    ranges.sort_unstable_by_key(|r| r.start());
    let sorted = std::mem::take(ranges);
    ranges.reserve(sorted.len());
    for range in sorted {
        push_merged(ranges, range);
    }
}

/// The buffers of a send split by the elements of a capability set: the
/// elements' bounds, sorted, and per element, plus the waiver bucket for what
/// lies under none of them, the bucket it fills and the time points the
/// bucket spans. `pieces` collects one valuation's pieces per bucket.
#[derive(Clone, Debug, Default)]
struct Partition {
    elements: Vec<(usize, usize)>,
    buckets: Vec<Vec<TransmissionType>>,
    spans: Vec<Option<(usize, usize)>>,
    pieces: Vec<Vec<TransmissionRange>>,
}

impl Partition {
    /// Splits `batch` by `elements`, the bounds of a capability set's
    /// elements in any order: a time point goes to the bucket of the first
    /// element, by bounds, that holds it, and one under no element to the
    /// waiver bucket, the last, up to the next element's start. The pieces a
    /// range is cut into are spelled anew, a valuation's pieces in one bucket
    /// stay one record, and each bucket keeps the order of `batch`.
    fn split(
        &mut self,
        elements: impl IntoIterator<Item = (usize, usize)>,
        batch: impl IntoIterator<Item = TransmissionType>,
    ) {
        let Partition { elements: els, buckets, spans, pieces } = self;
        els.clear();
        els.extend(elements);
        els.sort_unstable();
        let waiver = els.len();
        buckets.resize_with(waiver + 1, Vec::new);
        buckets.iter_mut().for_each(Vec::clear);
        spans.clear();
        spans.resize(waiver + 1, None);
        pieces.resize_with(waiver + 1, Vec::new);
        for (val, ranges) in batch {
            for r in ranges {
                let (mut lo, hi) = (r.start(), r.end());
                while lo <= hi {
                    let ix = els.iter().position(|(el, eh)| *el <= lo && lo <= *eh).unwrap_or(waiver);
                    let cut = if ix < waiver {
                        els[ix].1.min(hi)
                    } else {
                        // run to the next element's start, or to the end
                        els.iter().filter(|(el, _)| *el > lo).map(|(el, _)| *el - 1).min().unwrap_or(hi).min(hi)
                    };
                    pieces[ix].push(if lo == cut {
                        TransmissionRange::Single(lo)
                    } else {
                        TransmissionRange::Multiple(lo, cut)
                    });
                    spans[ix] = Some(match spans[ix] {
                        None => (lo, cut),
                        Some((a, b)) => (a.min(lo), b.max(cut)),
                    });
                    if cut == hi {
                        break;
                    }
                    lo = cut + 1;
                }
            }
            // The valuation is cloned into every bucket it reaches but the
            // last, which takes it.
            let Some(last) = pieces.iter().rposition(|rs| !rs.is_empty()) else {
                continue;
            };
            for ix in 0..last {
                if !pieces[ix].is_empty() {
                    buckets[ix].push((val.clone(), std::mem::take(&mut pieces[ix])));
                }
            }
            buckets[last].push((val, std::mem::take(&mut pieces[last])));
        }
    }

    /// The stamp bucket `ix` asks for: the cover of its span under its
    /// element, or for the waiver bucket the clamp-cover
    /// `types::cover_target` finds among `elements` (the capability set's, in
    /// its order). `None` when the bucket is empty or nothing can carry it.
    fn target(&self, ix: usize, elements: impl IntoIterator<Item = (usize, usize)>) -> Option<TDataTime> {
        let (lo, hi) = self.spans[ix]?;
        if ix < self.elements.len() {
            Some(TDataTime::covering(lo, hi))
        } else {
            cover_target(elements, lo, hi)
        }
    }

    /// Gives each bucket of the last split to `give` under the capability
    /// `caps` mints for its stamp, in order, and empties it. A bucket nothing
    /// can carry is dropped, and the waiver bucket relabelled; debug and
    /// checks builds refuse both ([`EMISSION_CHECKS`]). Each bucket is minted
    /// and given before the next is minted, so in such a build the buckets
    /// before a refused one have gone out when it fails (where the send this
    /// replaced minted every bucket before giving any): the run fails
    /// either way, and release builds send the same.
    fn send(
        &mut self,
        caps: &CapabilitySet<TDataTime>,
        give: &mut impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        let waiver = self.elements.len();
        for ix in 0..=waiver {
            if self.buckets[ix].is_empty() {
                continue;
            }
            let (lo, hi) = self.spans[ix].unwrap();
            if ix == waiver && crate::core::diag::diag().cover_probe {
                // THE WAIVER BUCKET IS THE SILENT LOSS PATH. A position lands
                // here when NO held capability covers it, and `cover_target`
                // then mints it under the floor instead -- relabelling it
                // upward. That keeps the verdict but detaches the batch time
                // from the positions inside it, which is what makes a
                // downstream `By(1)` consumer derive an illegal time. Under a
                // correct owed set nothing reaches here, so this probe line is
                // the detector for "the published floor outran the emission"
                // in release builds; debug and checks builds refuse it below.
                eprintln!(
                    "[WAIVER] uncovered span [{lo},{hi}] caps={:?}",
                    caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>()
                );
            }
            let cap = self
                .target(ix, caps.iter().filter_map(|c| c.time().bounds()))
                .and_then(|target| caps.try_delayed(&target));
            if let Some(cap) = cap {
                if EMISSION_CHECKS {
                    assert!(
                        ix < waiver,
                        "partitioned emission relabels [{lo},{hi}], which no held capability covers, up to {:?}: caps={:?}",
                        cap.time(),
                        caps.iter().map(|c| c.time()).collect::<Vec<_>>()
                    );
                }
                if ix == waiver {
                    count_relabel();
                }
                give(&cap, &mut self.buckets[ix]);
            } else {
                if crate::core::diag::diag().cover_probe {
                    eprintln!(
                        "[DROPPED] span [{lo},{hi}] caps={:?}",
                        caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>()
                    );
                }
                if EMISSION_CHECKS {
                    panic!(
                        "partitioned emission with no mintable cover for [{lo},{hi}]: caps={:?} bucket_tps={:?}",
                        caps.iter().map(|c| c.time()).collect::<Vec<_>>(),
                        self.buckets[ix]
                            .iter()
                            .map(|(_, rs)| rs.iter().map(|r| (r.start(), r.end())).collect::<Vec<_>>())
                            .collect::<Vec<_>>()
                    );
                }
            }
            self.buckets[ix].clear();
        }
    }
}

/// The staging and the sends as the operators wrote them before
/// `OutputStage`, frozen: the oracles of the tests. Where a send minted a
/// capability, its oracle gives the stamp it asked for.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::types::TransmissionRange::Single;
    use crate::types::{cover_target, range_to_transmission_range, TDataTime, TransmissionRange, Valuation};
    use std::ops::Range;

    /// `temporal_shared_functions::ranges_to_result`, removed.
    pub(crate) fn ranges_to_result(
        tuple: Vec<Constant>,
        vals: Vec<Range<usize>>,
        results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) {
        let ranges = vals
            .into_iter()
            .filter_map(|val| range_to_transmission_range(val))
            .collect::<Vec<TransmissionRange>>();
        if ranges.is_empty() {
            return;
        }
        let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
        merge_new_ranges(existing_ranges, ranges);
    }

    /// `temporal_shared_functions::transmission_ranges_to_result`, removed.
    pub(crate) fn transmission_ranges_to_result(
        tuple: Vec<Constant>,
        ranges: Vec<TransmissionRange>,
        results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) {
        if ranges.is_empty() {
            return;
        }
        let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
        merge_new_ranges(existing_ranges, ranges);
    }

    /// `temporal_shared_functions::merge_new_ranges`, removed.
    pub(crate) fn merge_new_ranges(existing: &mut Vec<TransmissionRange>, mut new_ranges: Vec<TransmissionRange>) {
        fn push_merged(out: &mut Vec<TransmissionRange>, range: TransmissionRange) {
            if let Some(last) = out.last_mut() {
                if range.start() <= last.end() + 1 {
                    let new_end = last.end().max(range.end());
                    last.set_range(last.start(), new_end);
                    return;
                }
            }
            out.push(range);
        }

        new_ranges.sort_unstable_by_key(|r| r.start());
        let old = std::mem::take(existing);
        existing.reserve(old.len() + new_ranges.len());

        let mut it_old = old.into_iter().peekable();
        let mut it_new = new_ranges.into_iter().peekable();
        loop {
            let take_old = match (it_old.peek(), it_new.peek()) {
                (Some(a), Some(b)) => a.start() <= b.start(),
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            let range = if take_old {
                it_old.next().unwrap()
            } else {
                it_new.next().unwrap()
            };
            push_merged(existing, range);
        }
    }

    /// `types::emit_cover_partitioned` (removed) up to its mints, with
    /// `elements` the bounds of the capability set in its order: each batch
    /// with the stamp it minted, `None` where it dropped the batch. A batch
    /// under an element lies inside it, so the element's own capability mints
    /// its cover; a stamp `cover_target` gives is reached by an element, which
    /// mints it.
    pub(crate) fn partition(
        elements: &[(usize, usize)],
        batch: Vec<(Valuation, Vec<TransmissionRange>)>,
    ) -> Vec<(Option<TDataTime>, Vec<(Valuation, Vec<TransmissionRange>)>)> {
        let mut elements_sorted: Vec<(usize, usize)> = elements.to_vec();
        elements_sorted.sort_unstable();
        let elements_in_order = elements;
        let elements = elements_sorted;
        // one bucket per element, plus the waiver bucket (index = elements.len())
        let mut buckets: Vec<Vec<(Valuation, Vec<TransmissionRange>)>> = vec![Vec::new(); elements.len() + 1];
        let mut spans: Vec<Option<(usize, usize)>> = vec![None; elements.len() + 1];
        for (val, ranges) in batch {
            let mut per: Vec<Vec<TransmissionRange>> = vec![Vec::new(); elements.len() + 1];
            for r in ranges {
                let (mut lo, hi) = (r.start(), r.end());
                while lo <= hi {
                    let ix = elements
                        .iter()
                        .position(|(el, eh)| *el <= lo && lo <= *eh)
                        .unwrap_or(elements.len());
                    let cut = if ix < elements.len() {
                        elements[ix].1.min(hi)
                    } else {
                        // run to the next element's start, or to the end
                        elements
                            .iter()
                            .filter(|(el, _)| *el > lo)
                            .map(|(el, _)| *el - 1)
                            .min()
                            .unwrap_or(hi)
                            .min(hi)
                    };
                    per[ix].push(if lo == cut {
                        TransmissionRange::Single(lo)
                    } else {
                        TransmissionRange::Multiple(lo, cut)
                    });
                    spans[ix] = Some(match spans[ix] {
                        None => (lo, cut),
                        Some((a, b)) => (a.min(lo), b.max(cut)),
                    });
                    if cut == hi {
                        break;
                    }
                    lo = cut + 1;
                }
            }
            for (ix, rs) in per.into_iter().enumerate() {
                if !rs.is_empty() {
                    buckets[ix].push((val.clone(), rs));
                }
            }
        }
        let mut out = Vec::new();
        for (ix, bucket) in buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let (lo, hi) = spans[ix].unwrap();
            let target = if ix < elements.len() {
                Some(TDataTime::covering(lo, hi))
            } else {
                // waiver bucket: clamp-cover under the minimal open element
                cover_target(elements_in_order.iter().copied(), lo, hi)
            };
            out.push((target, bucket));
        }
        out
    }

    /// The scan of the scalar sends and the single cover for the lowest
    /// time point staged.
    pub(crate) fn lowest(results: &HashMap<Valuation, Vec<TransmissionRange>>) -> usize {
        results.iter().map(|(_, vec)| vec[0].start()).min().unwrap()
    }

    /// The scan of the single cover and the cross product for the highest
    /// time point staged.
    pub(crate) fn highest(results: &HashMap<Valuation, Vec<TransmissionRange>>) -> usize {
        results
            .iter()
            .flat_map(|(_, v)| v.iter())
            .map(|r| r.end())
            .max()
            .unwrap()
    }

    /// The LETPAST aggregations' single cover through
    /// `types::emit_cover_from_set` (removed), up to its mint, with
    /// `elements` the bounds of the capability set in its order: the stamp of
    /// the staged batch, `None` where it dropped the batch.
    pub(crate) fn single_cover(
        elements: &[(usize, usize)],
        results: &HashMap<Valuation, Vec<TransmissionRange>>,
    ) -> Option<TDataTime> {
        cover_target(elements.iter().copied(), lowest(results), highest(results))
    }

    /// `types::min_stamp_clamped` up to its mint, with `cap` the bounds of
    /// the held capability.
    pub(crate) fn min_stamp(cap: Option<(usize, usize)>, lowest_tp: usize) -> TDataTime {
        let floor = cap.map(|(lo, _)| lo).unwrap_or(0);
        TDataTime::TimePoint(floor.max(lowest_tp))
    }

    /// The cross product's staging (`relational_operators`, removed).
    pub(crate) fn relational_ranges_to_result_unsorted_unmerged(
        tups: Vec<Valuation>,
        tps: usize,
        results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    ) {
        for tup in tups {
            results
                .entry(tup)
                .or_insert_with(|| Vec::new())
                .push(Single(tps))
        }
    }

    /// The cross product's sort and merge before it sends
    /// (`relational_operators`, removed).
    pub(crate) fn rational_sorted_merged_ranges(results: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
        for (_, vecs) in results.iter_mut() {
            merge_and_sort_ranges(vecs);
        }
    }

    fn merge_and_sort_ranges(ranges: &mut Vec<TransmissionRange>) {
        // Step 1: Sort the ranges by their start value
        ranges.sort_unstable_by(|a, b| a.start().cmp(&b.start()));

        // Step 2: Merge overlapping or bordering ranges
        let initial_capacity = (ranges.len() / 2).max(1);
        let mut merged_ranges: Vec<TransmissionRange> = Vec::with_capacity(initial_capacity);
        for range in ranges.clone() {
            if let Some(last) = merged_ranges.last_mut() {
                if range.start() <= last.end() + 1 {
                    // Merge the ranges by updating the end value
                    let new_end = last.end().max(range.end());
                    last.set_range(last.start(), new_end);
                } else {
                    // No overlap or adjacency, add the current range as a new entry
                    merged_ranges.push(range);
                }
            } else {
                // First range, just add it
                merged_ranges.push(range);
            }
        }

        *ranges = merged_ranges;
    }
}

#[cfg(test)]
mod tests {
    use super::{legacy, relabel_warning, OutputStage, Partition, EMISSION_CHECKS, RELABELLED_HERE};
    use crate::building_blocks::fast_hash::FastMap;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::frontier_domain::elements_on;
    use crate::tools::seed::DerivedSeed;
    use crate::types::TDataTime::{self, TimePoint};
    use crate::types::TransmissionRange::{self, Multiple, Single};
    use crate::types::{min_stamp_clamped, TransmissionType, Valuation};
    use itertools::{iproduct, Itertools};
    use rand::rngs::StdRng;
    use rand::RngExt;
    use std::ops::Range;
    use timely::dataflow::operators::{Capability, CapabilitySet};
    use timely::order::PartialOrder;

    type Map = FastMap<Valuation, Vec<TransmissionRange>>;

    /// What the sends of one call gave: each part's stamp and records, in
    /// order.
    type Sent = Vec<(TDataTime, Vec<TransmissionType>)>;

    fn val(k: usize) -> Valuation {
        vec![Int(k as i64)]
    }

    /// Every list of at most `n` items of `items`, in every order, repeats
    /// included, the empty one first.
    fn lists<T: Clone>(items: &[T], n: usize) -> Vec<Vec<T>> {
        (0..=n).flat_map(|k| std::iter::repeat_n(items.iter().cloned(), k).multi_cartesian_product()).collect()
    }

    /// Every range on `0..=max`, a time point spelled `Single`.
    fn ranges_on(max: usize) -> Vec<TransmissionRange> {
        (0..=max).flat_map(|a| (a..=max).map(move |b| if a == b { Single(a) } else { Multiple(a, b) })).collect()
    }

    /// The maximal runs of the set bits of `bits`, spelled as a stage spells
    /// them.
    fn runs_of(bits: u32) -> Vec<TransmissionRange> {
        let mut out: Vec<TransmissionRange> = Vec::new();
        for tp in (0..32).filter(|tp| bits & (1 << tp) != 0) {
            match out.last_mut() {
                Some(last) if last.end() + 1 == tp => last.set_range(last.start(), tp),
                _ => out.push(Single(tp)),
            }
        }
        out
    }

    /// Time points, bounded intervals and open elements on `0..=max`, and
    /// `Top`.
    fn capability_times(max: usize) -> Vec<TDataTime> {
        let mut times = elements_on(max);
        times.push(TDataTime::Top);
        times
    }

    fn bounds_of(times: &[TDataTime]) -> Vec<(usize, usize)> {
        times.iter().filter_map(TDataTime::bounds).collect()
    }

    /// A time with its spelling, which its `PartialEq` does not compare.
    fn spelled(t: &TDataTime) -> (u8, Option<(usize, usize)>) {
        let variant = match t {
            TimePoint(_) => 0,
            TDataTime::Interval(..) => 1,
            TDataTime::Top => 2,
        };
        (variant, t.bounds())
    }

    /// The parts of a frozen partition that went out.
    fn sent_of(parts: Vec<(Option<TDataTime>, Vec<TransmissionType>)>) -> Sent {
        parts.into_iter().filter_map(|(stamp, part)| stamp.map(|stamp| (stamp, part))).collect()
    }

    fn assert_sent(got: &Sent, want: &Sent, at: impl Fn() -> String) {
        assert_eq!(got, want, "{}", at());
        assert!(got.iter().zip(want).all(|(g, w)| spelled(&g.0) == spelled(&w.0)), "{}: {got:?}", at());
    }

    /// A `give` that records what it is given, taking the records as a
    /// session does.
    fn recorder(sent: &mut Sent) -> impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>) + '_ {
        move |cap: &Capability<TDataTime>, part: &mut Vec<TransmissionType>| {
            sent.push((cap.time().clone(), std::mem::take(part)))
        }
    }

    /// Runs `body` inside a timely operator with its initial capability, at
    /// `TDataTime::minimum()`, from which every capability time is minted.
    fn with_root(body: impl FnOnce(&Capability<TDataTime>) + Send + Sync + 'static) {
        use timely::container::CapacityContainerBuilder;
        use timely::dataflow::operators::generic::operator::source;
        timely::execute_directly(move |worker| {
            worker.dataflow::<TDataTime, _, _>(|scope| {
                source::<_, CapacityContainerBuilder<Vec<()>>, _, _>(scope, "Stage", |root, _| {
                    body(&root);
                    |_output| {}
                });
            });
        });
    }

    /// A capability set holding `times`, in their order, repeats included.
    fn caps_of(root: &Capability<TDataTime>, times: &[TDataTime]) -> CapabilitySet<TDataTime> {
        let mut caps = CapabilitySet::from_elem(root.clone());
        caps.downgrade(times);
        caps
    }

    /// A range of time points on 0..=12 as an operator stages it, empty and
    /// reversed ones included.
    fn range(rng: &mut StdRng) -> Range<usize> {
        rng.random_range(0..=12)..rng.random_range(0..=13)
    }

    /// A range on 0..=12, a time point spelled `Single`.
    fn canonical(rng: &mut StdRng) -> TransmissionRange {
        let a = rng.random_range(0..=12);
        match rng.random_range(a..=12) {
            b if b == a => Single(a),
            b => Multiple(a, b),
        }
    }

    /// A range on 0..=12, a time point spelled either way.
    fn either_spelling(rng: &mut StdRng) -> TransmissionRange {
        match (rng.random_range(0..3), canonical(rng)) {
            (0, Single(a)) => Multiple(a, a),
            (_, r) => r,
        }
    }

    /// At most `n` of `times`, in any order, repeats included.
    fn some_times(rng: &mut StdRng, times: &[TDataTime], n: usize) -> Vec<TDataTime> {
        (0..rng.random_range(0..=n)).map(|_| times[rng.random_range(0..times.len())].clone()).collect()
    }

    /// The ceiling cut of a bounded ONCE: ranges above `ceiling` go, one
    /// across it ends there, and a valuation left with none goes.
    fn cut_at(ceiling: usize) -> impl FnMut(&Valuation, &mut Vec<TransmissionRange>) -> bool {
        move |_, ranges| {
            ranges.retain_mut(|r| {
                if r.start() > ceiling {
                    return false;
                }
                if r.end() > ceiling {
                    r.set_range(r.start(), ceiling);
                }
                true
            });
            !ranges.is_empty()
        }
    }

    /// Whether the single cover `stamp` of a batch whose lowest time point is
    /// `lowest` relabels it, clamped up under the lowest open element.
    fn relabels(stamp: &Option<TDataTime>, lowest: usize) -> bool {
        stamp.as_ref().is_some_and(|stamp| stamp.bounds().is_some_and(|(from, _)| from != lowest))
    }

    /// Whether a time point of `ranges` lies under none of `elements`, so
    /// that a partitioned send puts it in the waiver bucket.
    fn under_no_element<'a>(elements: &[(usize, usize)], ranges: impl IntoIterator<Item = &'a TransmissionRange>) -> bool {
        ranges.into_iter().any(|r| r.points().any(|tp| !elements.iter().any(|&(lo, hi)| lo <= tp && tp <= hi)))
    }

    /// What the tests do in debug and checks builds in place of a send those
    /// builds refuse: both sides drain, only when they hold something, as the
    /// operators' blocks did.
    fn drain_both(stage: &mut OutputStage, map: &mut Map) {
        if !map.is_empty() {
            stage.drain().for_each(drop);
            map.drain().for_each(drop);
        }
    }

    /// One operation of the staging test, on valuation `val(k)` where it
    /// names one.
    #[derive(Debug)]
    enum Op {
        Ranges(usize, Vec<Range<usize>>),
        Transmission(usize, Vec<TransmissionRange>),
        /// `(k, tp)` pushed unmerged one by one, then joined.
        Unmerged(Vec<(usize, usize)>),
        Cut(usize),
        Drain,
        Scalar,
        SingleCover(Vec<TDataTime>),
        Partitioned(Vec<TDataTime>),
        Clear,
    }

    impl Op {
        /// A drain, a send or a clear: what an operator does with its stage
        /// at a flush point.
        fn flushes(&self) -> bool {
            matches!(self, Op::Drain | Op::Scalar | Op::SingleCover(_) | Op::Partitioned(_) | Op::Clear)
        }
    }

    /// An operation over the valuations `val(0..vals)`.
    fn draw(rng: &mut StdRng, times: &[TDataTime], vals: usize) -> Op {
        let k = rng.random_range(0..vals);
        let n = rng.random_range(0..=3);
        match rng.random_range(0..20) {
            0..=5 => Op::Ranges(k, (0..n).map(|_| range(rng)).collect()),
            6..=11 => Op::Transmission(k, (0..n).map(|_| either_spelling(rng)).collect()),
            12 | 13 => Op::Unmerged((0..n.max(1)).map(|_| (rng.random_range(0..vals), rng.random_range(0..=12))).collect()),
            14 => Op::Cut(rng.random_range(0..=12)),
            15 => Op::Drain,
            16 => Op::Scalar,
            17 => Op::SingleCover(some_times(rng, times, 2)),
            18 => {
                // An open element carries every part, so that no part is
                // dropped, which debug builds refuse.
                let mut times = some_times(rng, times, 2);
                times.insert(rng.random_range(0..=times.len()), TDataTime::open(rng.random_range(0..=12)));
                Op::Partitioned(times)
            }
            _ => Op::Clear,
        }
    }

    /// `op` on the stage and, through the frozen functions, on the map; a
    /// send gives what the frozen send gave from the map. As the operators'
    /// blocks did, a send drains the map only when it is not empty, and so
    /// does a clear, which stands for a scalar send with no capability.
    fn apply(op: &Op, stage: &mut OutputStage, map: &mut Map, root: &Capability<TDataTime>, at: &impl Fn() -> String) {
        let mut sent = Sent::new();
        match op {
            Op::Ranges(k, vals) => {
                stage.push_ranges(val(*k), vals.clone());
                legacy::ranges_to_result(val(*k), vals.clone(), map);
            }
            Op::Transmission(k, ranges) => {
                stage.push_transmission(val(*k), ranges.clone());
                legacy::transmission_ranges_to_result(val(*k), ranges.clone(), map);
            }
            Op::Unmerged(points) => {
                for &(k, tp) in points {
                    stage.push_point_unmerged(val(k), tp);
                    legacy::relational_ranges_to_result_unsorted_unmerged(vec![val(k)], tp, map);
                    assert_eq!(stage.staged.iter().collect_vec(), map.iter().collect_vec(), "{} unjoined", at());
                }
                stage.coalesce_all();
                legacy::rational_sorted_merged_ranges(map);
            }
            Op::Cut(ceiling) => {
                stage.retain(cut_at(*ceiling));
                map.retain(cut_at(*ceiling));
            }
            Op::Drain => {
                assert_eq!(stage.clone().drain().collect_vec(), map.iter().map(|(k, v)| (k.clone(), v.clone())).collect_vec(), "{} cloned", at());
                assert_eq!(stage.drain().collect_vec(), map.drain().collect_vec(), "{}", at());
            }
            Op::Scalar => {
                let lowest = (!map.is_empty()).then(|| legacy::lowest(map));
                let mut minted = None;
                stage.flush_scalar(
                    |lo| {
                        minted = Some(lo);
                        root.delayed(&TimePoint(lo))
                    },
                    recorder(&mut sent),
                );
                assert_eq!(minted, lowest, "{}", at());
                let want = lowest.map(|lo| (TimePoint(lo), map.drain().collect())).into_iter().collect();
                assert_sent(&sent, &want, at);
            }
            Op::SingleCover(times) => {
                let stamp = (!map.is_empty()).then(|| legacy::single_cover(&bounds_of(times), map));
                if EMISSION_CHECKS && stamp.as_ref().is_some_and(|stamp| relabels(stamp, legacy::lowest(map))) {
                    return drain_both(stage, map);
                }
                let batch: Vec<TransmissionType> = if map.is_empty() { Vec::new() } else { map.drain().collect() };
                let carried = stage.flush_single_cover(&caps_of(root, times), recorder(&mut sent));
                assert_eq!(carried, stamp.as_ref().is_none_or(Option::is_some), "{}", at());
                assert_sent(&sent, &stamp.flatten().map(|stamp| (stamp, batch)).into_iter().collect(), at);
            }
            Op::Partitioned(times) => {
                if EMISSION_CHECKS && under_no_element(&bounds_of(times), map.values().flatten()) {
                    return drain_both(stage, map);
                }
                let want = if map.is_empty() {
                    Sent::new()
                } else {
                    sent_of(legacy::partition(&bounds_of(times), map.drain().collect()))
                };
                stage.flush_partitioned(&caps_of(root, times), recorder(&mut sent));
                assert_sent(&sent, &want, at);
            }
            Op::Clear => {
                if EMISSION_CHECKS && !map.is_empty() {
                    return drain_both(stage, map);
                }
                stage.clear();
                if !map.is_empty() {
                    map.drain().for_each(drop);
                }
            }
        }
    }

    /// The stage holds what the map holds, in the map's order, with the
    /// map's lowest and highest time point.
    fn assert_same(stage: &OutputStage, map: &Map, at: &impl Fn() -> String) {
        assert_eq!(stage.staged.iter().collect_vec(), map.iter().collect_vec(), "{}", at());
        let lowest = (!map.is_empty()).then(|| legacy::lowest(map));
        let highest = (!map.is_empty()).then(|| legacy::highest(map));
        assert_eq!((stage.lowest(), stage.highest()), (lowest, highest), "{}", at());
        assert_eq!(stage.is_empty(), map.is_empty(), "{}", at());
    }

    /// Random sequences on a stage and on a map beside it driven by the
    /// frozen functions, once with room for 8 valuations and once with none:
    /// pushes of ranges (empty and reversed ones included) and of staged
    /// ranges (a time point spelled either way); unmerged time points joined
    /// at once; ceiling cuts; and drains, scalar sends, single covers and
    /// sends split by a capability set, or a clear. Two families: 10,000
    /// sequences of 60 operations over 6 valuations, and 2,000 of 120 over 40
    /// valuations, where a table outgrows one group of buckets, so that a cut
    /// can leave deleted slots behind, and a cut precedes half of the
    /// flushes.
    /// After every operation the stage holds what the map holds in the map's
    /// order, so the two have one layout, with the map's lowest and highest
    /// time point; every send gives what the frozen send gave from the map,
    /// in order and under the same stamps, and a scalar send hands its mint
    /// exactly the lowest time point. Before each drain, a clone of the stage
    /// drains in the map's order too.
    #[test]
    fn a_stage_is_the_frozen_map_after_every_operation() {
        let seeds = test_seeds!();
        let (base, test) = (seeds.base(), seeds.test());
        with_root(move |root| {
            let times = capability_times(12);
            for (vals, steps, sequences) in [(6, 60, 10_000u64), (40, 120, 2_000)] {
                for capacity in [8, 0] {
                    for seed in 0..sequences {
                        let family = DerivedSeed::new(base).label(test);
                        let family = if vals == 6 { family } else { family.label("40 valuations") };
                        let mut rng = family.index(seed).rng();
                        let (mut stage, mut map) = if capacity == 0 {
                            (OutputStage::default(), Map::default())
                        } else {
                            (OutputStage::with_capacity(capacity), Map::with_capacity_and_hasher(capacity, Default::default()))
                        };
                        for step in 0..steps {
                            let op = draw(&mut rng, &times, vals);
                            if vals > 6 && op.flushes() && rng.random_bool(0.5) {
                                let cut = Op::Cut(rng.random_range(0..=12));
                                let at = || format!("{vals} valuations, capacity {capacity}, seed {seed}, step {step}, {cut:?}");
                                apply(&cut, &mut stage, &mut map, root, &at);
                                assert_same(&stage, &map, &at);
                            }
                            let at = || format!("{vals} valuations, capacity {capacity}, seed {seed}, step {step}, {op:?}");
                            apply(&op, &mut stage, &mut map, root, &at);
                            assert_same(&stage, &map, &at);
                        }
                    }
                }
            }
        });
    }

    /// A flush of a stage that holds nothing leaves its map as it is, as the
    /// operators' `!results.is_empty()` guard left theirs, for each flush: a
    /// map a cut emptied keeps its deleted slots. Each table filled with 14,
    /// 20, 28, 40 or 56 valuations (56 fill 64 buckets, so the cut leaves
    /// deleted slots in its runs of full ones), cut to nothing, flushed and
    /// filled again with 1 to 120 (2,400 cases): the stage keeps the order of
    /// the map that was not flushed. Whether a drain of the emptied map would
    /// change that order is the table's matter, not the monitor's, so it is
    /// not asserted here: on these cases it does not, since a table puts a
    /// valuation into the first slot of its probe sequence that holds none,
    /// deleted or empty alike.
    #[test]
    fn a_flush_of_nothing_keeps_the_layout() {
        with_root(|root| {
            let caps = caps_of(root, &[TDataTime::open(0)]);
            for (n, m, flush) in iproduct!([14, 20, 28, 40, 56], 1..=120, ["partitioned", "single cover", "scalar", "clear"]) {
                let (mut stage, mut kept) = (OutputStage::with_capacity(8), Map::with_capacity_and_hasher(8, Default::default()));
                let push = |stage: &mut OutputStage, kept: &mut Map, k: usize| {
                    stage.push_ranges(val(k), vec![k % 13..k % 13 + 1]);
                    legacy::ranges_to_result(val(k), vec![k % 13..k % 13 + 1], kept);
                };
                (0..n).for_each(|k| push(&mut stage, &mut kept, k));
                stage.retain(|_, _| false);
                kept.retain(|_, _| false);
                let nothing = |_: &Capability<TDataTime>, _: &mut Vec<TransmissionType>| panic!("nothing is staged");
                match flush {
                    "partitioned" => stage.flush_partitioned(&caps, nothing),
                    "single cover" => assert!(stage.flush_single_cover(&caps, nothing)),
                    "scalar" => stage.flush_scalar(|_| panic!("nothing is staged"), nothing),
                    _ => stage.clear(),
                }
                (n..n + m).for_each(|k| push(&mut stage, &mut kept, k));
                let at = || format!("{n} then {m}, {flush}");
                assert_eq!(stage.staged.iter().collect_vec(), kept.iter().collect_vec(), "{}", at());
            }
        });
    }

    /// Every staged list on 0..=7 (the maximal runs of each of the 256 sets
    /// of time points) and every list of at most two ranges on 0..=8 pushed
    /// onto it (2,071, the empty one included), 530,176 cases: the merge is
    /// the frozen merge, spelling included, and a push stages what the
    /// frozen push staged, so an empty push onto nothing inserts no key.
    #[test]
    fn a_push_merges_as_the_frozen_push() {
        let existing: Vec<Vec<TransmissionRange>> = (0..256).map(runs_of).collect();
        let pushed = lists(&ranges_on(8), 2);
        assert_eq!(pushed.len(), 2_071);
        let (mut stage, mut map) = (OutputStage::with_capacity(8), Map::with_capacity_and_hasher(8, Default::default()));
        let mut cases = 0;
        for old in &existing {
            for new in &pushed {
                let at = || format!("{old:?} with {new:?} pushed");
                let mut merged = old.clone();
                super::merge_new_ranges(&mut merged, new.clone());
                let mut want = old.clone();
                legacy::merge_new_ranges(&mut want, new.clone());
                assert_eq!(merged, want, "{}", at());

                stage.drain().for_each(drop);
                map.drain().for_each(drop);
                for ranges in [old, new] {
                    stage.push_transmission(val(0), ranges.clone());
                    legacy::transmission_ranges_to_result(val(0), ranges.clone(), &mut map);
                }
                assert_eq!(stage.staged.iter().collect_vec(), map.iter().collect_vec(), "{}", at());
                cases += 1;
            }
        }
        assert_eq!(cases, 530_176);
    }

    /// The split of `batch` by `elements` and each part's stamp.
    fn split_parts(
        p: &mut Partition,
        elements: &[(usize, usize)],
        batch: Vec<TransmissionType>,
    ) -> Vec<(Option<TDataTime>, Vec<TransmissionType>)> {
        p.split(elements.iter().copied(), batch);
        (0..p.buckets.len())
            .filter(|&ix| !p.buckets[ix].is_empty())
            .map(|ix| (p.target(ix, elements.iter().copied()), p.buckets[ix].clone()))
            .collect()
    }

    /// Every list of at most three capability times on 0..=6 (time points,
    /// bounded intervals, open elements and `Top`, in every order, repeats
    /// included: 47,989) with every range on 0..=7 as the batch, 1,727,604
    /// cases: the parts, their order, records and stamps, and which of them
    /// are dropped, are the frozen partition's. One partition is reused
    /// throughout.
    #[test]
    fn a_split_is_the_frozen_partition() {
        let cap_lists = lists(&capability_times(6), 3);
        let ranges = ranges_on(7);
        assert_eq!((cap_lists.len(), ranges.len()), (47_989, 36));
        let mut p = Partition::default();
        for times in &cap_lists {
            let elements = bounds_of(times);
            for r in &ranges {
                let batch = vec![(val(0), vec![r.clone()])];
                let got = split_parts(&mut p, &elements, batch.clone());
                let want = legacy::partition(&elements, batch);
                let at = || format!("caps {times:?}, range {r:?}");
                assert_eq!(got, want, "{}", at());
                let stamps = |parts: &[(Option<TDataTime>, _)]| parts.iter().map(|(t, _)| t.as_ref().map(spelled)).collect_vec();
                assert_eq!(stamps(&got), stamps(&want), "{}", at());
            }
        }
    }

    /// 10,000 random batches of three valuations with three ranges each on
    /// 0..=12, overlapping and touching ones included, under at most three
    /// random capability times on 0..=12. Sent at once, a batch goes out as
    /// the frozen partition splits it as it is, and what is staged stays;
    /// staged and flushed, it goes out as the frozen partition splits what
    /// the frozen push staged. A bucket the frozen partition dropped is not
    /// given; debug and checks builds, which refuse a waiver bucket and a
    /// drop, leave out the batches with a time point under no element. Some
    /// batch goes out otherwise at once than staged: a send at once does not
    /// merge.
    #[test]
    fn a_send_is_the_frozen_partition_under_real_capabilities() {
        let seeds = test_seeds!();
        let (base, test) = (seeds.base(), seeds.test());
        with_root(move |root| {
            let times = capability_times(12);
            let (mut stage, mut map) = (OutputStage::with_capacity(8), Map::with_capacity_and_hasher(8, Default::default()));
            let mut at_once = OutputStage::default();
            at_once.push_ranges(val(9), vec![0..1]);
            let (mut sent_otherwise, mut sent) = (0, 0);
            for seed in 0..10_000u64 {
                let mut rng = DerivedSeed::new(base).label(test).index(seed).rng();
                let caps_times = some_times(&mut rng, &times, 3);
                let batch: Vec<TransmissionType> =
                    (0..3).map(|k| (val(k), (0..3).map(|_| canonical(&mut rng)).collect())).collect();
                let at = || format!("seed {seed}, caps {caps_times:?}, batch {batch:?}");
                let elements = bounds_of(&caps_times);
                let want_now = legacy::partition(&elements, batch.clone());
                for (tuple, ranges) in &batch {
                    stage.push_transmission(tuple.clone(), ranges.clone());
                    legacy::transmission_ranges_to_result(tuple.clone(), ranges.clone(), &mut map);
                }
                let want_staged = legacy::partition(&elements, map.drain().collect());
                if EMISSION_CHECKS && under_no_element(&elements, batch.iter().flat_map(|(_, ranges)| ranges)) {
                    stage.drain().for_each(drop);
                    continue;
                }
                let caps = caps_of(root, &caps_times);
                let (mut now, mut staged) = (Sent::new(), Sent::new());
                at_once.send_now(&caps, batch.clone(), recorder(&mut now));
                assert_sent(&now, &sent_of(want_now), at);
                assert_eq!(at_once.staged.len(), 1, "{}", at());
                stage.flush_partitioned(&caps, recorder(&mut staged));
                assert_sent(&staged, &sent_of(want_staged), at);
                assert!(stage.is_empty(), "{}", at());
                sent += 1;
                sent_otherwise += usize::from(now != staged);
            }
            let enough = if EMISSION_CHECKS { 100 } else { 1_000 };
            assert!(sent > enough && sent_otherwise > 0, "{sent} batches sent, {sent_otherwise} otherwise at once");
        });
    }

    /// Every list of at most two capability times on 0..=6 (1,333) under a
    /// stage holding one valuation at `lo` and another at `hi`, for every
    /// `lo <= hi` on 0..=7: the single cover sends the batch under the frozen
    /// single cover's stamp, or drops it where that dropped it, and says so.
    /// Under each capability time on 0..=6 that can carry its stamp,
    /// `min_stamp_clamped` mints the frozen stamp for every lowest time point
    /// on 0..=7. Debug and checks builds leave out the relabelling stamps,
    /// which they refuse.
    #[test]
    fn a_single_cover_and_a_min_stamp_are_the_frozen_stamps() {
        with_root(|root| {
            let times = capability_times(6);
            let cap_lists = lists(&times, 2);
            assert_eq!(cap_lists.len(), 1_333);
            let (mut stage, mut map) = (OutputStage::with_capacity(8), Map::with_capacity_and_hasher(8, Default::default()));
            for list in &cap_lists {
                let (caps, elements) = (caps_of(root, list), bounds_of(list));
                for lo in 0..=7 {
                    for hi in lo..=7 {
                        for (k, tp) in [(0, lo), (1, hi)] {
                            stage.push_ranges(val(k), vec![tp..tp + 1]);
                            legacy::ranges_to_result(val(k), vec![tp..tp + 1], &mut map);
                        }
                        let at = || format!("caps {list:?}, lo {lo}, hi {hi}");
                        let stamp = legacy::single_cover(&elements, &map);
                        if EMISSION_CHECKS && relabels(&stamp, lo) {
                            drain_both(&mut stage, &mut map);
                            continue;
                        }
                        let batch: Vec<TransmissionType> = map.drain().collect();
                        let mut sent = Sent::new();
                        let carried = stage.flush_single_cover(&caps, recorder(&mut sent));
                        assert_eq!(carried, stamp.is_some(), "{}", at());
                        assert_sent(&sent, &stamp.map(|stamp| (stamp, batch)).into_iter().collect(), at);
                    }
                }
            }
            for t in &times {
                let held = root.delayed(t);
                for lowest in 0..=7 {
                    let want = legacy::min_stamp(t.bounds(), lowest);
                    let clamps = t.bounds().is_some_and(|(floor, _)| floor > lowest);
                    if held.time().less_equal(&want) && !(EMISSION_CHECKS && clamps) {
                        let minted = min_stamp_clamped(&held, lowest);
                        assert_eq!(spelled(minted.time()), spelled(&want), "held {t:?}, lowest {lowest}");
                    }
                }
            }
        });
    }

    /// The message of the panic `f` raises, or `None` when it returns.
    fn panic_of(f: impl FnOnce()) -> Option<String> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).err().map(|e| {
            e.downcast_ref::<String>().cloned().or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string())).unwrap_or_default()
        })
    }

    /// A stage holding `val(k)` at the `k`-th of `tps`.
    fn staged_at(tps: &[usize]) -> OutputStage {
        let mut stage = OutputStage::default();
        for (k, &tp) in tps.iter().enumerate() {
            stage.push_ranges(val(k), vec![tp..tp + 1]);
        }
        stage
    }

    /// Each emission that relabels or drops a verdict, built on purpose,
    /// under a capability open from 5: debug and checks builds refuse it with
    /// a message naming it, and release builds send as before.
    /// - Time point 2 in a partitioned send lies in the waiver bucket: release
    ///   builds send it under time point 5.
    /// - Under no capability at all it is dropped: release builds send
    ///   nothing, and the message is the one of the send this replaced.
    /// - Time points 2 and 3 in a single cover: release builds send them
    ///   under time point 5.
    /// - A min stamp at 2 under the held capability open from 5: release
    ///   builds stamp the batch at 5.
    /// - A clear of a staged verdict: release builds drop it.
    ///
    /// Release builds count each relabelled send once for the warning at the
    /// end of the run, and count no drop; a refused send counts nothing. The
    /// count read here is this thread's, so other tests relabelling in
    /// parallel do not move it.
    #[test]
    fn a_relabelling_or_dropping_emission_is_refused_in_debug_and_checks_builds() {
        with_root(|root| {
            let open_5 = caps_of(root, &[TDataTime::open(5)]);
            let one = |tp: usize| (val(0), vec![Single(tp)]);
            let cases: [(&str, Box<dyn Fn() -> (Option<String>, Sent)>, Sent, bool); 5] = [
                (
                    "partitioned emission relabels [2,2], which no held capability covers, up to TimePoint(5)",
                    Box::new(|| {
                        let (mut stage, mut sent) = (staged_at(&[2]), Sent::new());
                        (panic_of(|| stage.flush_partitioned(&open_5, recorder(&mut sent))), sent)
                    }),
                    vec![(TimePoint(5), vec![one(2)])],
                    true,
                ),
                (
                    "partitioned emission with no mintable cover for [2,2]: caps=[] bucket_tps=[[(2, 2)]]",
                    Box::new(|| {
                        let (mut stage, mut sent) = (staged_at(&[2]), Sent::new());
                        (panic_of(|| stage.flush_partitioned(&CapabilitySet::new(), recorder(&mut sent))), sent)
                    }),
                    vec![],
                    false,
                ),
                (
                    "single-cover emission relabels [2,3] up to TimePoint(5)",
                    Box::new(|| {
                        let (mut stage, mut sent) = (staged_at(&[2, 3]), Sent::new());
                        (panic_of(|| assert!(stage.flush_single_cover(&open_5, recorder(&mut sent)))), sent)
                    }),
                    {
                        // the batch in the order of the map staged_at stands for
                        let mut map = Map::default();
                        for (k, tp) in [(0, 2), (1, 3)] {
                            legacy::ranges_to_result(val(k), vec![tp..tp + 1], &mut map);
                        }
                        vec![(TimePoint(5), map.drain().collect())]
                    },
                    true,
                ),
                (
                    "min-stamped emission relabels time point 2 up to 5: held capability Interval(5, 18446744073709551615)",
                    Box::new(|| {
                        let (mut stage, mut sent) = (staged_at(&[2]), Sent::new());
                        let held = root.delayed(&TDataTime::open(5));
                        (panic_of(|| stage.flush_scalar(|lo| min_stamp_clamped(&held, lo), recorder(&mut sent))), sent)
                    }),
                    vec![(TimePoint(5), vec![one(2)])],
                    true,
                ),
                (
                    "a scalar send dropped 1 staged valuation(s), the lowest time point Some(2), with no capability to send them under",
                    Box::new(|| {
                        let mut stage = staged_at(&[2]);
                        let refused = panic_of(|| stage.clear());
                        assert!(EMISSION_CHECKS || stage.is_empty(), "release builds drop it");
                        (refused, Sent::new())
                    }),
                    vec![],
                    false,
                ),
            ];
            for (message, emit, released, relabels) in cases {
                let before = RELABELLED_HERE.with(|n| n.get());
                let (refused, sent) = emit();
                let counted = RELABELLED_HERE.with(|n| n.get()) - before;
                assert_eq!(counted, usize::from(relabels && !EMISSION_CHECKS), "relabels counted: {message}");
                if EMISSION_CHECKS {
                    assert!(refused.as_deref().is_some_and(|m| m.starts_with(message)), "{message}: {refused:?}");
                } else {
                    assert_eq!(refused, None, "release builds refuse nothing: {message}");
                    assert_sent(&sent, &released, || message.to_string());
                    if relabels {
                        let warning = relabel_warning().unwrap();
                        assert!(warning.starts_with("warning: ") && warning.contains("relabelled"), "{warning}");
                    }
                }
            }
        });
    }
}
