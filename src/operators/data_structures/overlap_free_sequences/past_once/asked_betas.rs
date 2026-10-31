//! A key of a ONCE that a sink asks (`Once::asked`): the time points of its
//! betas, and nothing that grows with time. Where ONCE holds is read off them
//! and the timestamps when a question comes (`holds_at`); a time message
//! changes nothing, so the key is never swept and emits nothing of its own.
//! A window without an end keeps its earliest beta alone, which reaches every
//! time point a later one reaches.
//!
//! An answer reads exact timestamps only: a time point's own (`resolved_ts`)
//! and the first time point that can carry a timestamp of at least a given
//! one (`first_carrying`). Every beta below that time point lies more than b
//! below the question, and the timestamps of the betas from there to the
//! question ascend with them, so one beta decides: the last one at least a
//! below the question. A timestamp the answer needs that is not known leaves
//! the answer open (`None`), never false. Once the timestamps it read are
//! known, no later timestamp changes the answer.

use std::ops::Range;

use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::core::run::{Run, RunSet};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::past_temporal::once_due::first_carrying;
use crate::operators::past_temporal::past_operators::resolved_ts;
use crate::state::agenda::{AgendaSlot, Banded};
use crate::timeunits::TimeInterval;
use crate::types::TransmissionRange;

/// The betas of a key of a ONCE that a sink asks (module doc).
#[derive(Clone, Debug)]
pub struct AskedBetas {
    betas: RunSet,
    interval: TimeInterval,
}

impl AskedBetas {
    pub fn new(interval: TimeInterval) -> AskedBetas {
        AskedBetas { betas: RunSet::new(), interval }
    }

    /// The earliest beta kept: for [0,*), the first time point ONCE holds at.
    /// The merged join's probed ONCE[0,*) side reads it as well.
    pub fn holds_from(&self) -> Option<usize> {
        self.betas.as_slice().first().map(|run| run.lo)
    }

    /// A beta at `tp`: a window without an end keeps the earliest alone.
    fn insert(&mut self, run: Run) {
        if !self.interval.is_infinite() {
            return self.betas.insert(run);
        }
        if self.holds_from().map_or(true, |first| run.lo < first) {
            self.betas.clear();
            self.betas.insert(Run::point(run.lo));
        }
    }

    /// The last beta in `[from, i]` whose timestamp is at most `target`, read
    /// by binary search over the runs, then inside the last run whose first
    /// time point qualifies; `None` while a timestamp it reads is not known.
    fn last_reaching(&self, from: usize, i: usize, target: usize, obs: &mut ObservationSequence) -> Option<Option<usize>> {
        let runs = self.betas.as_slice();
        let first = runs.partition_point(|r| r.hi < from);
        let end = runs.partition_point(|r| r.lo <= i);
        if first >= end {
            return Some(None);
        }
        let clip = |r: &Run| Run { lo: r.lo.max(from), hi: r.hi.min(i) };
        // The runs whose first time point qualifies form a prefix.
        let (mut lo, mut hi) = (first, end);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if resolved_ts(obs, clip(&runs[mid]).lo)? <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let Some(last) = lo.checked_sub(1).filter(|k| *k >= first) else {
            return Some(None);
        };
        let run = clip(&runs[last]);
        // Inside it, the time points that qualify form a prefix too.
        let (mut lo, mut hi) = (run.lo + 1, run.hi + 1);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if resolved_ts(obs, mid)? <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Some(Some(lo - 1))
    }
}

impl OverlapFreeSequencesPast for AskedBetas {
    fn insert_beta(&mut self, tp: usize, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert(Run::point(tp));
        Vec::new()
    }

    /// Each range as one run; nothing is emitted.
    fn insert_betas(&mut self, ranges: &[TransmissionRange], _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        for range in ranges {
            self.insert(Run::from(range));
        }
        Vec::new()
    }

    /// Never reached: an asked ONCE names no band.
    fn update(&mut self, _obs: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        Vec::new()
    }

    fn clean_up(&mut self, frontier_tp: usize, obs: &mut ObservationSequence, _state: &mut TemporalStateCleanerSpecial) -> CleanUp {
        self.clean_below(frontier_tp, obs)
    }

    /// A bounded window, at the timestamped time point `f` below every
    /// question still to come: the betas more than b below `f`'s timestamp
    /// reach no such question and go (`first_carrying`, the certificate the
    /// answer reads). An unbounded window keeps its beta.
    fn clean_below(&mut self, f: usize, obs: &mut ObservationSequence) -> CleanUp {
        if self.interval.is_infinite() {
            return CleanUp::Keep;
        }
        let Some(ts_f) = resolved_ts(obs, f) else {
            return CleanUp::Keep;
        };
        let from = first_carrying(obs, ts_f.saturating_sub(self.interval.get_raw_end()));
        self.betas.remove_below(from);
        if self.betas.is_empty() {
            CleanUp::CleanUp
        } else {
            CleanUp::Keep
        }
    }

    /// The first beta of a bounded window: its window's end lets the clean-up
    /// drop it, and it reaches no position below itself.
    fn first_due(&self) -> Option<(usize, usize)> {
        if self.interval.is_infinite() {
            return None;
        }
        self.holds_from().map(|first| (first, first))
    }

    fn window_end(&self) -> Option<usize> {
        (!self.interval.is_infinite()).then(|| self.interval.get_raw_end())
    }

    /// No clock: nothing is read off the highest time point.
    fn set_max_tp(&mut self, _max_tp: usize) {}

    fn min_tp(&mut self) -> Option<usize> {
        self.holds_from()
    }

    fn min_max_len(&mut self) -> (usize, usize, usize) {
        let runs = self.betas.as_slice();
        (runs.first().map_or(0, |r| r.lo), runs.last().map_or(0, |r| r.hi), runs.len())
    }

    /// Whether ONCE holds at `i` (module doc), per window:
    /// - [0,*): the earliest beta lies at or below `i`; no timestamp is read;
    /// - [a,*), a > 0: the earliest beta lies at or below `i`, at least a
    ///   below it (it has the smallest timestamp);
    /// - [a,b]: the last beta from `first_carrying(ts_i - b)` up to `i` whose
    ///   timestamp is at most `ts_i - a` lies at most b below `i`.
    fn holds_at(&mut self, i: usize, obs: &mut ObservationSequence) -> Option<bool> {
        let a = self.interval.get_start();
        if self.interval.is_infinite() && a == 0 {
            return Some(self.holds_from().is_some_and(|first| first <= i));
        }
        let ts_i = resolved_ts(obs, i)?;
        if self.interval.is_infinite() {
            let Some(first) = self.holds_from().filter(|first| *first <= i) else {
                return Some(false);
            };
            return Some(ts_i.saturating_sub(resolved_ts(obs, first)?) >= a);
        }
        let Some(target) = ts_i.checked_sub(a) else {
            return Some(false);
        };
        let b = self.interval.get_raw_end();
        let from = first_carrying(obs, ts_i.saturating_sub(b));
        let Some(j) = self.last_reaching(from, i, target, obs)? else {
            return Some(false);
        };
        Some(ts_i - resolved_ts(obs, j)? <= b)
    }
}

/// An asked key is never swept: it has no slot and rejects every band.
impl AgendaSlot for AskedBetas {
    fn slot(&self) -> Option<usize> {
        None
    }
}

impl Banded for AskedBetas {
    fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::AskedBetas;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast;
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange;

    fn rng_of(seed: u64) -> impl FnMut(usize) -> usize {
        let mut x = seed | 1;
        move |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        }
    }

    /// The four window classes: [0,b], [a,b], [0,*), [a,*).
    fn interval(rng: &mut impl FnMut(usize) -> usize) -> TimeInterval {
        let a = [0, 0, 1, 2, 3][rng(5)];
        if rng(3) == 0 {
            TimeInterval::new(a, TS::INFINITY)
        } else {
            TimeInterval::new(a, TS::new(a + rng(5)))
        }
    }

    /// Non-decreasing timestamps with ties and jumps over `n` time points.
    fn timestamps(rng: &mut impl FnMut(usize) -> usize, n: usize) -> Vec<usize> {
        let mut ts = Vec::with_capacity(n);
        let mut clock = rng(3);
        for _ in 0..n {
            ts.push(clock);
            clock += [0, 0, 1, 1, 2, 4][rng(6)];
        }
        ts
    }

    /// The betas as ranges of one to three time points.
    fn betas(rng: &mut impl FnMut(usize) -> usize, n: usize) -> Vec<TransmissionRange> {
        (0..rng(7))
            .map(|_| {
                let lo = rng(n);
                let hi = (lo + rng(3)).min(n - 1);
                if lo == hi { TransmissionRange::Single(lo) } else { TransmissionRange::Multiple(lo, hi) }
            })
            .collect()
    }

    fn oracle(interval: TimeInterval, ts: &[usize], points: &[usize], i: usize) -> bool {
        let (a, b) = (interval.get_start(), interval.get_raw_end());
        points.iter().any(|&j| j <= i && ts[i] - ts[j] >= a && (interval.is_infinite() || ts[i] - ts[j] <= b))
    }

    fn points(ranges: &[TransmissionRange]) -> Vec<usize> {
        ranges.iter().flat_map(TransmissionRange::points).collect()
    }

    fn sequence(ts: &[usize]) -> ObservationSequence {
        let mut obs = ObservationSequence::init();
        for (tp, &t) in ts.iter().enumerate() {
            obs.insert(tp, t);
        }
        obs
    }

    /// With every timestamp known, `holds_at(i)` is ONCE at `i`: some beta
    /// `j <= i` with `a <= ts_i - ts_j <= b`, over random timestamps with
    /// ties, random beta sets in any order and all four window classes.
    #[test]
    fn holds_at_reads_the_window_over_every_beta() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base());
        for _ in 0..2000 {
            let n = 1 + rng(20);
            let interval = interval(&mut rng);
            let ts = timestamps(&mut rng, n);
            let ranges = betas(&mut rng, n);
            let mut obs = sequence(&ts);
            let mut key = AskedBetas::new(interval);
            key.insert_betas(&ranges, &mut obs);
            let points = points(&ranges);
            for i in 0..n {
                assert_eq!(key.holds_at(i, &mut obs), Some(oracle(interval, &ts, &points, i)), "{interval:?}, ts {ts:?}, betas {points:?}, at {i}");
            }
        }
    }

    /// A missing own timestamp leaves the answer open (but for [0,*), which
    /// reads none), and so does a missing timestamp of a beta the answer
    /// reads: never `Some(false)` where the answer is not known.
    #[test]
    fn an_open_timestamp_leaves_the_answer_open() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base() ^ 0x77);
        for _ in 0..2000 {
            let n = 2 + rng(20);
            let interval = interval(&mut rng);
            let ts = timestamps(&mut rng, n);
            let ranges = betas(&mut rng, n);
            let missing = rng(n);
            let mut obs = ObservationSequence::init();
            for (tp, &t) in ts.iter().enumerate() {
                if tp != missing {
                    obs.insert(tp, t);
                }
            }
            let mut key = AskedBetas::new(interval);
            key.insert_betas(&ranges, &mut obs);
            let points = points(&ranges);
            for i in 0..n {
                let got = key.holds_at(i, &mut obs);
                match got {
                    Some(h) => assert_eq!(h, oracle(interval, &ts, &points, i), "{interval:?}, ts {ts:?}, betas {points:?}, {missing} missing, at {i}"),
                    None => assert!(
                        i == missing || points.contains(&missing),
                        "open without a reason: {interval:?}, betas {points:?}, at {i}"
                    ),
                }
                if i == missing && !(interval.is_infinite() && interval.get_start() == 0) {
                    assert_eq!(got, None, "the question's own timestamp is missing");
                }
            }
        }
    }

    /// The clean-up at a timestamped time point `f` changes no answer from
    /// `f` on, and a key whose betas all went reports `CleanUp`.
    #[test]
    fn the_clean_up_keeps_every_answer_from_its_time_point_on() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base() ^ 0x1234);
        for _ in 0..2000 {
            let n = 1 + rng(20);
            let interval = interval(&mut rng);
            let ts = timestamps(&mut rng, n);
            let ranges = betas(&mut rng, n);
            let mut obs = sequence(&ts);
            let mut key = AskedBetas::new(interval);
            key.insert_betas(&ranges, &mut obs);
            let f = rng(n);
            let before: Vec<_> = (f..n).map(|i| key.holds_at(i, &mut obs)).collect();
            let mut cleaned = key.clone();
            let verdict = cleaned.clean_below(f, &mut obs);
            let after: Vec<_> = (f..n).map(|i| cleaned.holds_at(i, &mut obs)).collect();
            assert_eq!(before, after, "{interval:?}, ts {ts:?}, betas {:?}, cleaned at {f}", points(&ranges));
            if interval.is_infinite() {
                assert!(verdict == CleanUp::Keep && cleaned.holds_from() == key.holds_from(), "an unbounded window keeps its beta");
            } else {
                assert_eq!(verdict == CleanUp::CleanUp, cleaned.holds_from().is_none(), "a key without a beta left goes");
            }
        }
    }

    /// A window without an end keeps its earliest beta alone, in any
    /// insertion order.
    #[test]
    fn an_unbounded_window_keeps_its_earliest_beta() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base() ^ 0x99);
        for _ in 0..500 {
            let interval = TimeInterval::new(rng(3), TS::INFINITY);
            let mut obs = ObservationSequence::init();
            let mut key = AskedBetas::new(interval);
            let mut lowest = usize::MAX;
            for _ in 0..1 + rng(8) {
                let tp = rng(30);
                lowest = lowest.min(tp);
                key.insert_beta(tp, &mut obs);
            }
            assert_eq!(key.holds_from(), Some(lowest));
            assert_eq!(key.min_max_len(), (lowest, lowest, 1));
        }
    }
}
