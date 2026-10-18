//! The record contract of the temporal operators' run lists.
//!
//! Every temporal operator keeps, per key, lists of runs sorted by time
//! point: ONCE and EVENTUALLY their emitted runs and their parked betas,
//! SINCE and UNTIL (and their negated forms) one list of emitted runs and one
//! of parked betas per subscriber, PREVIOUS and NEXT their runs, SINCE and
//! UNTIL their alpha runs. What they share lives here:
//!
//! - [`RunKey`], the order a run list is searched by, and [`search`] and
//!   [`neighbours`], the one binary search over it;
//! - [`BetaRecord`], a record of betas (the formal `Seq` of a parked beta, or
//!   the witness side of a `Sat`, OOOMon/Temporal.thy:5-6), and
//!   [`band_span`], the runs a band of time points reaches;
//! - [`RunRecord`], a record of betas with the positions it emitted (the
//!   formal `Sat`), and [`check_runs`], the structural part of the formal
//!   well-formedness `wf_Sats` (Temporal.thy:178-182) and `wf_Sat_pre`
//!   (Temporal.thy:97-101).
//!
//! Every search is a partition point over the list's key; it finds what the
//! hand-written three-way bisections it replaced found on every list that is
//! sorted by that key ([`check_runs`] asserts it for the record lists).

use std::ops::Range;

/// A run of a sorted run list: the order a search finds it by.
pub trait RunKey {
    /// The key the list is sorted by: a search for `tp` lands on the first
    /// run whose key is at least `tp`.
    fn search_key(&self) -> usize;

    /// Whether the only run of a one-run list counts as lying at or above
    /// `tp`. By default the same rule as on a longer list; some record types
    /// order a single run by another field.
    fn single_is_succ(&self, tp: usize) -> bool {
        self.search_key() >= tp
    }
}

/// The first run whose key is at least `tp` (`runs.len()` when there is
/// none): where a run keyed `tp` goes in.
pub fn insertion_point<R: RunKey>(runs: &[R], tp: usize) -> usize {
    runs.partition_point(|r| r.search_key() < tp)
}

/// The run a search for `tp` lands on: the insertion point, except that a
/// one-run list asks its run.
pub fn search<R: RunKey>(runs: &[R], tp: usize) -> usize {
    if let [only] = runs {
        return if only.single_is_succ(tp) { 0 } else { 1 };
    }
    insertion_point(runs, tp)
}

/// The runs right below and right at or above `tp`, as indices.
pub fn neighbours<R: RunKey>(runs: &[R], tp: usize) -> (Option<usize>, Option<usize>) {
    let at = search(runs, tp);
    (at.checked_sub(1), (at < runs.len()).then_some(at))
}

/// A record of betas.
pub trait BetaRecord: RunKey {
    /// The first and the last beta time point the record stands for.
    fn witnesses(&self) -> (usize, usize);

    /// The end of the alpha stretch beside the witnesses, where the record
    /// keeps it: past, the last time point after the last witness that alpha
    /// holds through; future, the first time point of the alpha stretch that
    /// ends right below the first witness.
    fn seq(&self) -> Option<usize> {
        None
    }
}

/// Which way a record's outputs lie from its witnesses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// ONCE and SINCE: outputs at and after the witnesses.
    Past,
    /// EVENTUALLY and UNTIL: outputs at and before the witnesses.
    Future,
}

/// A record of betas together with the positions it has emitted, `[lowest,
/// highest]`: the memory that keeps a position from being emitted twice.
pub trait RunRecord: BetaRecord + Clone {
    const DIRECTION: Direction;
    /// Whether the first witness stays the first witness of the outputs. A
    /// type whose clean-up rule raises a run's first witness once it has left
    /// the window, keeping the outputs as the record of what was emitted,
    /// sets it to `false`: its outputs may start below the first witness.
    const KEEPS_FIRST_WITNESS: bool = true;
    fn lowest_out(&self) -> usize;
    fn highest_out(&self) -> usize;
    fn set_lowest_out(&mut self, v: usize);
    fn set_highest_out(&mut self, v: usize);
}

/// How a band `[lo, hi]` of time points selects runs: each family's rule as
/// its operators apply it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Band {
    /// ONCE and EVENTUALLY runs that keep one witness: the runs whose key
    /// lies in `[lo, hi]`. A band that falls between two keys selects the run
    /// right above it.
    Key,
    /// ONCE and EVENTUALLY runs that keep both witnesses: the runs whose
    /// witnesses meet `[lo, hi]`. A band that meets none selects nothing when
    /// it falls between two runs, the last run when it lies above every run
    /// and the first run when it lies below every run.
    Witnesses,
    /// Bounded SINCE with a window starting at 0: among the runs whose key
    /// (their last witness) is at most `hi`, the first to the last whose
    /// alpha stretch reaches `lo - 1`. Such a run's outputs start at its
    /// first beta, and only its last beta moves their end. The keys ascend
    /// (every insertion goes through the search, a merge keeps the absorbed
    /// run's key or a larger one below the next run's, clean-up and
    /// unparking only remove), so the cut at `hi` is a partition point; the
    /// stretch ends need not ascend, so the reach test scans.
    SinceReach,
    /// Bounded SINCE with a window starting above 0: the same, among the
    /// runs whose first witness is at most `hi`. A run's first beta decides
    /// where its outputs start, so a run takes part as soon as that beta
    /// reaches the band, also when its later betas do not. The first
    /// witnesses ascend (see [`check_runs`]), so the cut is a partition point.
    SinceReachByFirst,
    /// Bounded UNTIL: from the first run whose key is at least `lo`, up to
    /// the first whose alpha stretch starts above `hi + 1`.
    UntilReach,
    /// SINCE with an unbounded window: from the first run whose key or alpha
    /// stretch reaches `lo - 1` to the last run (a scan, as the test reads the
    /// stretch).
    SinceOpen,
    /// UNTIL with an unbounded window: from the first run whose key reaches
    /// `lo - 1` to the last run.
    UntilOpen,
}

/// The runs `band` selects for `[lo, hi]`, as an index range (end excluded).
pub fn band_span<R: BetaRecord>(runs: &[R], band: Band, lo: usize, hi: usize) -> Option<Range<usize>> {
    let len = runs.len();
    match band {
        Band::Key => {
            let from = runs.partition_point(|r| r.search_key() < lo);
            let to = runs.partition_point(|r| r.search_key() <= hi);
            if from < to {
                Some(from..to)
            } else if from == to && from < len {
                Some(from..from + 1)
            } else {
                None
            }
        }
        Band::Witnesses => {
            let from = runs.partition_point(|r| r.witnesses().1 < lo);
            let to = runs.partition_point(|r| r.witnesses().0 <= hi);
            if from < to {
                Some(from..to)
            } else if from < len && to > 0 {
                None
            } else if to > 0 {
                Some(to - 1..to)
            } else if from < len {
                Some(from..from + 1)
            } else {
                None
            }
        }
        Band::SinceReach | Band::SinceReachByFirst => {
            let below = if band == Band::SinceReach {
                runs.partition_point(|r| r.search_key() <= hi)
            } else {
                runs.partition_point(|r| r.witnesses().0 <= hi)
            };
            let reaches = |r: &R| seq_of(r) + 1 >= lo;
            let first = runs[..below].iter().position(reaches)?;
            let last = runs[..below].iter().rposition(reaches)?;
            Some(first..last + 1)
        }
        Band::UntilReach => {
            let from = runs.partition_point(|r| r.search_key() < lo);
            let mut span: Option<Range<usize>> = None;
            for (i, r) in runs.iter().enumerate().skip(from) {
                if hi + 1 < seq_of(r) {
                    break;
                }
                if r.search_key() < lo {
                    continue;
                }
                span = Some(span.map_or(i..i + 1, |s| s.start..i + 1));
            }
            span
        }
        Band::SinceOpen => {
            let reaches = |x: usize| x >= lo || x + 1 == lo;
            let first = runs.iter().position(|r| reaches(r.search_key()) || reaches(seq_of(r)))?;
            Some(first..len)
        }
        Band::UntilOpen => {
            let first = runs.partition_point(|r| r.search_key() + 1 < lo);
            (first < len).then_some(first..len)
        }
    }
}

fn seq_of<R: BetaRecord>(r: &R) -> usize {
    r.seq().expect("a SINCE or UNTIL band over records without an alpha stretch")
}

/// Whether a record list's `seq` fields are the ends of its alpha stretches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stretch {
    /// SINCE and UNTIL.
    Kept,
    /// ONCE, EVENTUALLY and the negated families: the field is absent or
    /// carries no stretch.
    Unused,
}

/// The first violation of the structural well-formedness of `runs`, if any.
///
/// Per record (`wf_Sat_pre`): the first witness is at most the last, the
/// lowest output at most the highest, and the outputs lie on the record's
/// side of its witnesses (past: they start at or after the first witness,
/// unless the type raises it, see [`RunRecord::KEEPS_FIRST_WITNESS`], and end
/// at or after the last; future: they start at or before the first and end at
/// or before the last). With [`Stretch::Kept`] the outputs also stay
/// inside the alpha stretch (past: they end at or before it; future: it
/// starts at or before them).
///
/// Between neighbours (`wf_Sats`): the witnesses ascend strictly (`sorted_wrt
/// (highest_tp x < lowest_tp y)`), and no two neighbours are connected, i.e.
/// their outputs neither overlap nor touch. The formal pair test also asks
/// that their witness and alpha stretches overlap; under the per-record
/// bounds that follows from the outputs, so it is the output test.
pub fn violation<R: RunRecord>(runs: &[R], stretch: Stretch) -> Option<String> {
    for (i, r) in runs.iter().enumerate() {
        let (first, last) = r.witnesses();
        let (low, high) = (r.lowest_out(), r.highest_out());
        if first > last {
            return Some(format!("run {i}: first witness {first} above the last {last}"));
        }
        if low > high {
            return Some(format!("run {i}: outputs [{low}, {high}] are empty"));
        }
        let side = match R::DIRECTION {
            Direction::Past => (low >= first || !R::KEEPS_FIRST_WITNESS) && high >= last,
            Direction::Future => low <= first && high <= last,
        };
        if !side {
            return Some(format!(
                "run {i}: outputs [{low}, {high}] on the wrong side of the witnesses [{first}, {last}]"
            ));
        }
        if let (Stretch::Kept, Some(s)) = (stretch, r.seq()) {
            let inside = match R::DIRECTION {
                Direction::Past => high <= s,
                Direction::Future => s <= low,
            };
            if !inside {
                return Some(format!("run {i}: outputs [{low}, {high}] leave the alpha stretch ending at {s}"));
            }
        }
    }
    for (i, pair) in runs.windows(2).enumerate() {
        let (a, b) = (&pair[0], &pair[1]);
        if a.witnesses().1 >= b.witnesses().0 {
            return Some(format!(
                "runs {i} and {}: witnesses {:?} and {:?} do not ascend",
                i + 1,
                a.witnesses(),
                b.witnesses()
            ));
        }
        if a.lowest_out() <= b.highest_out() && b.lowest_out() <= a.highest_out().saturating_add(1) {
            return Some(format!(
                "runs {i} and {}: outputs [{}, {}] and [{}, {}] overlap or touch",
                i + 1,
                a.lowest_out(),
                a.highest_out(),
                b.lowest_out(),
                b.highest_out()
            ));
        }
    }
    None
}

/// Asserts the structural well-formedness of `runs` (see [`violation`]).
#[track_caller]
pub fn check_runs<R: RunRecord>(runs: &[R], stretch: Stretch) {
    if let Some(v) = violation(runs, stretch) {
        panic!("{}: {v}", std::any::type_name::<R>());
    }
}

/// Asserts that `runs` is sorted by its key, the precondition of every search
/// over a list that holds no emitted runs (parked betas).
#[track_caller]
pub fn check_keys<R: RunKey>(runs: &[R]) {
    if let Some(i) = runs.windows(2).position(|p| p[0].search_key() > p[1].search_key()) {
        panic!(
            "{}: keys {} and {} at {i} and {} do not ascend",
            std::any::type_name::<R>(),
            runs[i].search_key(),
            runs[i + 1].search_key(),
            i + 1
        );
    }
}

/// A per-key structure whose run lists are well-formed between operations.
pub trait CheckedRuns {
    /// Asserts the well-formedness of every run list the structure holds.
    fn check(&self);

    /// Hands `out` back after the check, which runs in debug builds, in the
    /// library's unit tests and under the `checks` feature: every operation
    /// that changes the structure ends with it.
    #[inline(always)]
    #[track_caller]
    fn checked<T>(&self, out: T) -> T {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check();
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A formal `Sat` (OOOMon/Temporal.thy:5): witnesses, alpha stretch end
    /// and outputs, in one direction.
    #[derive(Clone, Copy, Debug)]
    struct Sat<const PAST: bool> {
        lowest_tp: usize,
        highest_tp: usize,
        seq: usize,
        lowest_out: usize,
        highest_out: usize,
    }

    impl<const PAST: bool> RunKey for Sat<PAST> {
        fn search_key(&self) -> usize {
            self.highest_tp
        }
    }
    impl<const PAST: bool> BetaRecord for Sat<PAST> {
        fn witnesses(&self) -> (usize, usize) {
            (self.lowest_tp, self.highest_tp)
        }
        fn seq(&self) -> Option<usize> {
            Some(self.seq)
        }
    }
    impl<const PAST: bool> RunRecord for Sat<PAST> {
        const DIRECTION: Direction = if PAST { Direction::Past } else { Direction::Future };
        fn lowest_out(&self) -> usize {
            self.lowest_out
        }
        fn highest_out(&self) -> usize {
            self.highest_out
        }
        fn set_lowest_out(&mut self, v: usize) {
            self.lowest_out = v;
        }
        fn set_highest_out(&mut self, v: usize) {
            self.highest_out = v;
        }
    }

    // The formal definitions, transcribed (Temporal.thy:11-27, 97-101, 178-182).
    fn wf_overlapping(a: usize, b: usize, c: usize, d: usize) -> bool {
        a.min(b) <= c.max(d) && c.min(d) <= a.max(b)
    }
    fn connected<const PAST: bool>(s1: &Sat<PAST>, s2: &Sat<PAST>) -> bool {
        let outputs = wf_overlapping(s1.lowest_out, s1.highest_out + 1, s2.lowest_out, s2.highest_out);
        let stretch = if PAST {
            wf_overlapping(s1.lowest_tp, s1.seq + 1, s2.lowest_tp, s2.seq)
        } else {
            wf_overlapping(s1.seq, s1.highest_tp + 1, s2.seq, s2.highest_tp)
        };
        stretch && outputs
    }
    fn wf_sat_pre<const PAST: bool>(s: &Sat<PAST>) -> bool {
        s.lowest_tp <= s.highest_tp
            && s.lowest_out <= s.highest_out
            && if PAST {
                s.lowest_out >= s.lowest_tp && s.highest_out >= s.highest_tp && s.highest_out <= s.seq
            } else {
                s.lowest_out <= s.lowest_tp && s.highest_out <= s.highest_tp && s.seq <= s.lowest_out
            }
    }
    fn wf_sats<const PAST: bool>(runs: &[Sat<PAST>]) -> bool {
        runs.iter().all(wf_sat_pre)
            && runs.iter().enumerate().all(|(i, x)| runs[i + 1..].iter().all(|y| x.highest_tp < y.lowest_tp))
            && !runs.windows(2).any(|p| connected(&p[0], &p[1]))
    }

    fn sats<const PAST: bool>(max: usize) -> Vec<Sat<PAST>> {
        let mut out = Vec::new();
        for lowest_tp in 0..=max {
            for highest_tp in 0..=max {
                for seq in 0..=max {
                    for lowest_out in 0..=max {
                        for highest_out in 0..=max {
                            out.push(Sat { lowest_tp, highest_tp, seq, lowest_out, highest_out });
                        }
                    }
                }
            }
        }
        out
    }

    /// `violation` with the alpha stretch kept is the structural part of the
    /// formal well-formedness, exactly: on every list of one or two records
    /// with fields in 0..=4 (both directions), and on 200,000 random lists of
    /// three.
    #[test]
    fn violation_is_the_formal_well_formedness() {
        fn agree<const PAST: bool>(runs: &[Sat<PAST>]) {
            assert_eq!(violation(runs, Stretch::Kept).is_none(), wf_sats(runs), "{runs:?}");
        }
        fn direction<const PAST: bool>() {
            let all = sats::<PAST>(4);
            for a in &all {
                agree(&[*a]);
                if !wf_sat_pre(a) {
                    continue;
                }
                for b in &all {
                    agree(&[*a, *b]);
                }
            }
            let mut lcg: u64 = 0x5a75;
            let mut next = move |n: usize| {
                lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (lcg >> 33) as usize % n
            };
            let valid: Vec<_> = all.iter().filter(|s| wf_sat_pre(s)).copied().collect();
            for _ in 0..200_000 {
                let runs = [valid[next(valid.len())], valid[next(valid.len())], valid[next(valid.len())]];
                agree(&runs);
            }
        }
        direction::<true>();
        direction::<false>();
    }

    /// Without the alpha stretch, a record list passes exactly when it passes
    /// the formal well-formedness with the narrowest stretch the outputs
    /// allow (past: ending at the last output; future: starting at the first).
    #[test]
    fn violation_without_stretch_assumes_the_outputs_stretch() {
        fn direction<const PAST: bool>() {
            let narrow = |s: Sat<PAST>| Sat { seq: if PAST { s.highest_out } else { s.lowest_out }, ..s };
            let all = sats::<PAST>(4);
            for a in &all {
                for b in all.iter().filter(|b| b.seq == 0) {
                    let runs = [*a, *b];
                    let formal = wf_sats(&[narrow(*a), narrow(*b)]);
                    assert_eq!(violation(&runs, Stretch::Unused).is_none(), formal, "{runs:?}");
                }
            }
        }
        direction::<true>();
        direction::<false>();
    }
}
