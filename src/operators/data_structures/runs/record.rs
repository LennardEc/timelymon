//! The record contract of the temporal operators' run lists.
//!
//! Every temporal operator keeps, per key, lists of runs sorted by time
//! point: ONCE and EVENTUALLY their emitted runs and their parked betas,
//! SINCE and UNTIL (and their negated forms) one list of emitted runs and one
//! of parked betas per subscriber, PREVIOUS and NEXT their runs, SINCE and
//! UNTIL their alpha runs. What they share lives here:
//!
//! - [`RunKey`], the order a run list is searched by, and [`search`] and
//!   [`neighbours`], the one binary search over it ([`neighbours_with`] reads
//!   one run as it is about to become);
//! - [`BetaRecord`], a record of betas (the formal `Seq` of a parked beta, or
//!   the witness side of a `Sat`, OOOMon/Temporal.thy:5-6);
//! - [`BandGroup`], a group of items in a list a band reads (a record is a
//!   group of one item), and [`band_span`], the items a band of time points
//!   reaches;
//! - [`RunRecord`], a record of betas with the positions it emitted (the
//!   formal `Sat`), and [`check_runs`], the structural part of the formal
//!   well-formedness `wf_Sats` (Temporal.thy:178-182) and `wf_Sat_pre`
//!   (Temporal.thy:97-101).
//!
//! Every search is a partition point over the list's key; it finds what the
//! hand-written three-way bisections it replaced found on every list that is
//! sorted by that key ([`check_runs`] asserts it for the record lists).

use std::ops::Range;

use crate::core::run::Run;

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
    insertion_point_holding(runs, tp, |_| None)
}

/// The run a search for `tp` lands on: the insertion point, except that a
/// one-run list asks its run.
pub fn search<R: RunKey>(runs: &[R], tp: usize) -> usize {
    search_holding(runs, tp, |_| None)
}

/// The runs right below and right at or above `tp`, as indices.
pub fn neighbours<R: RunKey>(runs: &[R], tp: usize) -> (Option<usize>, Option<usize>) {
    around(search(runs, tp), runs.len())
}

/// What [`neighbours`] finds once the run at index `at` has become `held`,
/// without writing it. The search reads that run as `held`; it knows the run
/// by its address, so it probes the runs that the search probes on the list
/// with `held` written in, whatever their order.
pub fn neighbours_with<R: RunKey>(runs: &[R], at: usize, held: &R, tp: usize) -> (Option<usize>, Option<usize>) {
    let replaced = &runs[at];
    around(search_holding(runs, tp, |r| std::ptr::eq(r, replaced).then_some(held)), runs.len())
}

/// [`insertion_point`], a run read as the run `held_for` gives for it, if any.
fn insertion_point_holding<'h, R: RunKey + 'h>(runs: &[R], tp: usize, held_for: impl Fn(&R) -> Option<&'h R>) -> usize {
    runs.partition_point(|r| held_for(r).unwrap_or(r).search_key() < tp)
}

/// [`search`], a run read as the run `held_for` gives for it, if any.
fn search_holding<'h, R: RunKey + 'h>(runs: &[R], tp: usize, held_for: impl Fn(&R) -> Option<&'h R>) -> usize {
    if let [only] = runs {
        return if held_for(only).unwrap_or(only).single_is_succ(tp) { 0 } else { 1 };
    }
    insertion_point_holding(runs, tp, held_for)
}

/// The runs right below and right at or above the place `at` of a list of
/// `len` runs.
fn around(at: usize, len: usize) -> (Option<usize>, Option<usize>) {
    (at.checked_sub(1), (at < len).then_some(at))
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

/// What the items of a group read for one of their fields (see [`Group`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    /// Each item reads its own time point.
    Own,
    /// Every item reads this time point.
    At(usize),
}

impl Reading {
    /// What the item `tp` reads.
    pub fn at(self, tp: usize) -> usize {
        match self {
            Reading::Own => tp,
            Reading::At(v) => v,
        }
    }

    /// The first of the items `items` that reads at least `x`. What they read
    /// does not decrease along them, so those that do form a suffix.
    fn first_at_least(self, items: Run, x: usize) -> Option<usize> {
        match self {
            Reading::Own => Some(items.lo.max(x)).filter(|tp| *tp <= items.hi),
            Reading::At(v) => (v >= x).then_some(items.lo),
        }
    }
}

/// What a band reads of a group of items: the time points that name the
/// items, ascending, and what each item reads as its key, as its first and
/// its last witness, and as the end of its alpha stretch where the list keeps
/// one.
#[derive(Clone, Copy, Debug)]
pub struct Group {
    pub items: Run,
    pub key: Reading,
    pub witnesses: (Reading, Reading),
    pub seq: Option<Reading>,
}

/// An element of a list that a band reads (see [`band_span`]): a group of
/// items. Along the list, item by item, the keys and the witnesses never
/// decrease; the ends of the alpha stretches may.
pub trait BandGroup {
    fn group(&self) -> Group;
}

/// A record is a group of one item, named by the record's key, that reads
/// the record's own fields.
impl<R: BetaRecord> BandGroup for R {
    #[inline]
    fn group(&self) -> Group {
        let key = self.search_key();
        let (first, last) = self.witnesses();
        Group {
            items: Run::point(key),
            key: Reading::At(key),
            witnesses: (Reading::At(first), Reading::At(last)),
            seq: self.seq().map(Reading::At),
        }
    }
}

/// An item of a list of groups: the item `tp` of the group at index `run`.
/// The order is the order in which the list holds its items.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Entry {
    pub run: usize,
    pub tp: usize,
}

/// The items a band selects: every item from `first` to `last`, both
/// included, in list order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Members {
    pub first: Entry,
    pub last: Entry,
}

impl Members {
    /// The groups that hold the selected items, as an index range (end
    /// excluded): on a record list, the selected records.
    pub fn runs(&self) -> Range<usize> {
        self.first.run..self.last.run + 1
    }
}

/// How a band `[lo, hi]` of time points selects items: each family's rule as
/// its operators apply it. A rule reads the items of a list in list order
/// (see [`band_span`]); on a record list the items are its runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Band {
    /// ONCE and EVENTUALLY runs that keep one witness: the items whose key
    /// lies in `[lo, hi]`. A band that falls between two keys selects the
    /// item right above it.
    Key,
    /// ONCE and EVENTUALLY runs that keep both witnesses: the items whose
    /// witnesses meet `[lo, hi]`. A band that meets none selects nothing when
    /// it falls between two items, the last item when it lies above every
    /// item and the first item when it lies below every item.
    Witnesses,
    /// Bounded SINCE with a window starting at 0: among the items whose key
    /// (their last witness) is at most `hi`, the first to the last whose
    /// alpha stretch reaches `lo - 1`. Such a run's outputs start at its
    /// first beta, and only its last beta moves their end. The keys ascend
    /// (every insertion goes through the search, a merge keeps the absorbed
    /// run's key or a larger one below the next run's, clean-up and
    /// unparking only remove), so the cut at `hi` is a partition point; the
    /// stretch ends need not ascend, so the reach test scans.
    SinceReach,
    /// Bounded SINCE with a window starting above 0: the same, among the
    /// items whose first witness is at most `hi`. A run's first beta decides
    /// where its outputs start, so a run takes part as soon as that beta
    /// reaches the band, also when its later betas do not. The first
    /// witnesses ascend (see [`check_runs`]), so the cut is a partition point.
    SinceReachByFirst,
    /// Bounded UNTIL: from the first item whose key is at least `lo`, up to
    /// the first whose alpha stretch starts above `hi + 1`.
    UntilReach,
    /// SINCE with an unbounded window: from the first item whose key or
    /// alpha stretch reaches `lo - 1` to the last item (a scan, as the test
    /// reads the stretch). The stretch runs on past the last witness, so it
    /// can reach `lo - 1` where the key does not.
    SinceOpen,
    /// UNTIL with an unbounded window: from the first item whose key reaches
    /// `lo - 1` to the last item. Its alpha stretch is the one that ends
    /// right below the first witness, so it starts below the key and reaches
    /// `lo - 1` only where the key does: SINCE's test would select the same
    /// items, and the key alone is a partition point.
    UntilOpen,
}

/// The items `band` selects for `[lo, hi]` in a list of groups, as the first
/// and the last of them. Every rule reads the list as if each group were
/// written out item by item. Inside a group it finds its first and its last
/// item in closed form from what the items read (see [`Reading`]), so a group
/// costs what one record costs. On a record list, [`Members::runs`] is the
/// selected records.
pub fn band_span<G: BandGroup>(groups: &[G], band: Band, lo: usize, hi: usize) -> Option<Members> {
    let list = ItemList(groups);
    let (start, end) = (list.start(), list.end());
    let members = |first: Entry, last: Entry| Some(Members { first, last });
    match band {
        Band::Key => {
            let from = list.first_at_least(|g| g.key, lo);
            let to = list.first_above(|g| g.key, hi);
            if from < to {
                members(from, list.before(to))
            } else if from == to && from < end {
                members(from, from)
            } else {
                None
            }
        }
        Band::Witnesses => {
            let from = list.first_at_least(|g| g.witnesses.1, lo);
            let to = list.first_above(|g| g.witnesses.0, hi);
            if from < to {
                members(from, list.before(to))
            } else if from < end && to > start {
                None
            } else if to > start {
                let last = list.before(to);
                members(last, last)
            } else if from < end {
                members(from, from)
            } else {
                None
            }
        }
        Band::SinceReach | Band::SinceReachByFirst => {
            let below = if band == Band::SinceReach {
                list.first_above(|g| g.key, hi)
            } else {
                list.first_above(|g| g.witnesses.0, hi)
            };
            // an alpha stretch reaches `lo - 1` when it ends there or later
            let reach = lo.saturating_sub(1);
            let first = list
                .groups_before(below)
                .find_map(|(run, g, items)| seq_of(&g).first_at_least(items, reach).map(|tp| Entry { run, tp }))?;
            let last = list
                .groups_before(below)
                .rev()
                .find_map(|(run, g, items)| (seq_of(&g).at(items.hi) >= reach).then_some(Entry { run, tp: items.hi }))?;
            members(first, last)
        }
        Band::UntilReach => {
            let mut span: Option<Members> = None;
            for (run, g, items) in list.groups_from(list.first_at_least(|g| g.key, lo)) {
                // the first item whose alpha stretch starts above `hi + 1`
                // ends the band
                let stop = (hi + 1).checked_add(1).and_then(|x| seq_of(&g).first_at_least(items, x));
                let last = stop.map_or(Some(items.hi), |tp| tp.checked_sub(1).filter(|t| *t >= items.lo));
                // before it, an item whose key lies below `lo` is passed over
                let first = last.and_then(|last| g.key.first_at_least(Run::new(items.lo, last), lo));
                if let (Some(tp), Some(last)) = (first, last) {
                    let first = span.map_or(Entry { run, tp }, |s| s.first);
                    span = Some(Members { first, last: Entry { run, tp: last } });
                }
                if stop.is_some() {
                    break;
                }
            }
            span
        }
        Band::SinceOpen => {
            // a time point reaches `lo - 1` when it is `lo - 1` or later
            let reach = lo.saturating_sub(1);
            let first = list.groups_from(start).find_map(|(run, g, items)| {
                // the alpha stretch is read only where the key does not reach
                let tp = match g.key.first_at_least(items, reach) {
                    Some(tp) if tp == items.lo => tp,
                    by_key => by_key.into_iter().chain(seq_of(&g).first_at_least(items, reach)).min()?,
                };
                Some(Entry { run, tp })
            })?;
            members(first, list.before(end))
        }
        Band::UntilOpen => {
            // the items whose key lies below `lo - 1` come first
            let first = list.first_at_least(|g| g.key, lo.saturating_sub(1));
            (first < end).then(|| Members { first, last: list.before(end) })
        }
    }
}

fn seq_of(g: &Group) -> Reading {
    g.seq.expect("a SINCE or UNTIL band over items without an alpha stretch")
}

/// A list of groups read item by item. A position is an item, or the end of
/// the list, `Entry { run: len, tp: 0 }`, which lies after every item.
struct ItemList<'a, G>(&'a [G]);

impl<G: BandGroup> ItemList<'_, G> {
    fn end(&self) -> Entry {
        Entry { run: self.0.len(), tp: 0 }
    }

    /// The first item, or the end of an empty list.
    fn start(&self) -> Entry {
        self.0.first().map_or(self.end(), |g| Entry { run: 0, tp: g.group().items.lo })
    }

    /// The first item that reads at least `x` in `field`, or the end. What
    /// the items read in `field` never decreases along the list, so one
    /// binary search over the groups finds the group that holds it.
    fn first_at_least(&self, field: impl Fn(&Group) -> Reading, x: usize) -> Entry {
        let run = self.0.partition_point(|g| {
            let g = g.group();
            field(&g).at(g.items.hi) < x
        });
        match self.0.get(run) {
            Some(g) => {
                let g = g.group();
                let tp = field(&g).first_at_least(g.items, x).expect("the group's last item reads at least x");
                Entry { run, tp }
            }
            None => self.end(),
        }
    }

    /// The first item that reads more than `x` in `field`, or the end.
    fn first_above(&self, field: impl Fn(&Group) -> Reading, x: usize) -> Entry {
        x.checked_add(1).map_or(self.end(), |y| self.first_at_least(field, y))
    }

    /// The item right before `at`, which lies after the first item.
    fn before(&self, at: Entry) -> Entry {
        match self.0.get(at.run) {
            Some(g) if at.tp > g.group().items.lo => Entry { run: at.run, tp: at.tp - 1 },
            _ => Entry { run: at.run - 1, tp: self.0[at.run - 1].group().items.hi },
        }
    }

    /// The items before `at`, a group at a time: the group's index, what it
    /// reads, and the names of its items that lie before `at`.
    fn groups_before(&self, at: Entry) -> impl DoubleEndedIterator<Item = (usize, Group, Run)> + '_ {
        let whole = (0..at.run).map(|run| {
            let g = self.0[run].group();
            (run, g, g.items)
        });
        let cut = self.0.get(at.run).map(|g| g.group()).filter(|g| at.tp > g.items.lo);
        whole.chain(cut.map(move |g| (at.run, g, Run::new(g.items.lo, at.tp - 1))))
    }

    /// The items from `at` on, a group at a time.
    fn groups_from(&self, at: Entry) -> impl Iterator<Item = (usize, Group, Run)> + '_ {
        (at.run..self.0.len()).map(move |run| {
            let g = self.0[run].group();
            let lo = if run == at.run { at.tp } else { g.items.lo };
            (run, g, Run::new(lo, g.items.hi))
        })
    }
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
