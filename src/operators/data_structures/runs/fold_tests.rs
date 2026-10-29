//! The fold module against the frozen loops, insert handlers and grouping
//! passes it replaced (`legacy_fold`): on every small run list, the state
//! and the emitted ranges (order and empty ranges included) are equal, and so
//! is NOT SINCE's report of a skipped extension. Where a rule was changed,
//! the new rule equals the frozen code on every case the change does not
//! concern, and its properties below are asserted on the cases that are
//! well-formed and grow in order.
//!
//! Each case also evaluates three properties of the rules, recorded and
//! printed (run with `--nocapture`), asserted only for the changed rules:
//! - **duplicate**: a position is emitted that the runs already held, or
//!   twice (the formal `novel_output`, OOOMon/Temporal.thy:313-314, is the
//!   whole output);
//! - **lost**: a position an extension adds to its run (from the run's end
//!   to the extension's bound), or one of a new run's outputs, lies outside
//!   every run afterwards;
//! - **ill-formed**: a well-formed list (`record::violation`) is not
//!   well-formed afterwards.
//!
//! Domains: lists of up to three runs whose fields lie in `0..=n` and that
//! satisfy the per-record well-formedness of their type (witnesses ascend,
//! outputs on the record's side, past outputs inside the alpha stretch,
//! future ones after its start); neighbours' witnesses ascend strictly and
//! their outputs are disjoint (touching allowed). Pending extensions reach
//! into `0..=n + 1`, on ascending indices. SINCE's extensions stay inside the
//! run's alpha stretch when they raise it, as every caller ensures.
//!
//! A run of betas whose records each extend one run alone goes in by its
//! first and its last record (`fold::extend_alone`); on the insert domains it
//! is compared with the per-point inserts it stands for.

use std::fmt::Debug;
use std::ops::Range;

use super::fold::{
    extend_alone, extended, extends_alone, fold_extend, fold_grouped, group_extensions, insert_run, meets, meets_with, reaches, Alone, Branch,
    Cursor, Emit, FoldRules, GroupKey, GroupRules, InsertRules, Lowering, Order, Pending,
};
use std::marker::PhantomData;
use super::legacy_fold::{once as old_once, since as old_since, until as old_until};
use super::range_insert::emitted_multiset;
use super::record::{neighbours, violation, BetaRecord, Direction, RunKey, RunRecord, Stretch};
use super::rules::{
    EarliestFirstTakeStretch, Eventually, LatestLast, NotSince, NotUntil, Once, Since, SinceTime, TakeFirst, TakeLast, TakeLastFarthestStretch,
    Until,
};
use crate::operators::data_structures::overlap_free_partial_sequences::types as ofps;
use crate::operators::data_structures::overlap_free_sequences::types as ofs;

/// A record type under test: its fields, and how to build it from the formal
/// fields (first witness, last witness, alpha stretch end, lowest and highest
/// output) when the type can hold them.
trait Rec: RunRecord + Debug {
    const STRETCH: Stretch;
    fn fields(&self) -> [usize; 5];
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self>;
    fn set_seq(&mut self, _s: usize) {}
}

impl Rec for ofs::PastSat0 {
    const STRETCH: Stretch = Stretch::Unused;
    fn fields(&self) -> [usize; 5] {
        [self.tp, self.lowest, self.highest, 0, 0]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (s == 0 && lo == f && hi >= l).then(|| ofs::PastSat0 { tp: l, lowest: lo, highest: hi })
    }
}
impl Rec for ofs::PastSatA {
    const STRETCH: Stretch = Stretch::Unused;
    fn fields(&self) -> [usize; 5] {
        [self.lowest_tp, self.highest_tp, self.lowest, self.highest, 0]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (s == 0 && lo >= f && hi >= l).then(|| ofs::PastSatA { lowest_tp: f, highest_tp: l, lowest: lo, highest: hi })
    }
}
impl Rec for ofs::FutureSat0 {
    const STRETCH: Stretch = Stretch::Unused;
    fn fields(&self) -> [usize; 5] {
        [self.tp, self.lowest, self.highest, 0, 0]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (s == 0 && hi == l && lo <= f).then(|| ofs::FutureSat0 { tp: f, lowest: lo, highest: hi })
    }
}
impl Rec for ofs::FutureSatA {
    const STRETCH: Stretch = Stretch::Unused;
    fn fields(&self) -> [usize; 5] {
        [self.lowest_tp, self.highest_tp, self.lowest, self.highest, 0]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (s == 0 && lo <= f && hi <= l).then(|| ofs::FutureSatA { lowest_tp: f, highest_tp: l, lowest: lo, highest: hi })
    }
}
impl Rec for ofps::PastSat0 {
    const STRETCH: Stretch = Stretch::Kept;
    fn fields(&self) -> [usize; 5] {
        [self.tp, self.lowest_out, self.seq, self.highest_out, 0]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (lo == f && hi >= l && hi <= s).then(|| ofps::PastSat0 { tp: l, lowest_out: lo, seq: s, highest_out: hi })
    }
    fn set_seq(&mut self, s: usize) {
        self.seq = s;
    }
}
impl Rec for ofps::PastSatA {
    const STRETCH: Stretch = Stretch::Kept;
    fn fields(&self) -> [usize; 5] {
        [self.prev_tp, self.current_tp, self.lowest_out, self.seq, self.highest_out]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (lo >= f && hi >= l && hi <= s)
            .then(|| ofps::PastSatA { prev_tp: f, current_tp: l, lowest_out: lo, seq: s, highest_out: hi })
    }
    fn set_seq(&mut self, s: usize) {
        self.seq = s;
    }
}
impl Rec for ofps::FutureSat0 {
    const STRETCH: Stretch = Stretch::Kept;
    fn fields(&self) -> [usize; 5] {
        [self.tp, self.seq, self.lowest_out, self.highest_out, 0]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (hi == l && lo <= f && s <= lo).then(|| ofps::FutureSat0 { tp: f, seq: s, lowest_out: lo, highest_out: hi })
    }
    fn set_seq(&mut self, s: usize) {
        self.seq = s;
    }
}
impl Rec for ofps::FutureSatA {
    const STRETCH: Stretch = Stretch::Kept;
    fn fields(&self) -> [usize; 5] {
        [self.prev_tp, self.current_tp, self.seq, self.lowest_out, self.highest_out]
    }
    fn formal(f: usize, l: usize, s: usize, lo: usize, hi: usize) -> Option<Self> {
        (lo <= f && hi <= l && s <= lo)
            .then(|| ofps::FutureSatA { prev_tp: f, current_tp: l, seq: s, lowest_out: lo, highest_out: hi })
    }
    fn set_seq(&mut self, s: usize) {
        self.seq = s;
    }
}

/// Every record of type `R` with fields in `0..=n`.
fn records<R: Rec>(n: usize) -> Vec<R> {
    let mut out = Vec::new();
    for f in 0..=n {
        for l in f..=n {
            for s in 0..=n {
                for lo in 0..=n {
                    for hi in lo..=n {
                        out.extend(R::formal(f, l, s, lo, hi));
                    }
                }
            }
        }
    }
    out
}

/// Every list of up to `len` records of `rs` whose neighbours' witnesses
/// ascend strictly and whose outputs are disjoint.
fn lists<R: Rec>(rs: &[R], len: usize) -> Vec<Vec<R>> {
    let mut all = vec![Vec::new()];
    let mut frontier: Vec<Vec<R>> = vec![Vec::new()];
    for _ in 0..len {
        let mut next = Vec::new();
        for l in &frontier {
            for r in rs {
                if let Some(a) = l.last() {
                    if a.witnesses().1 >= r.witnesses().0 || a.highest_out() >= r.lowest_out() {
                        continue;
                    }
                }
                let mut l2 = l.clone();
                l2.push(r.clone());
                next.push(l2);
            }
        }
        all.extend(next.iter().cloned());
        frontier = next;
    }
    all
}

/// The positions the runs' outputs hold, as a bit set.
fn held<R: RunRecord>(runs: &[R]) -> u128 {
    runs.iter().fold(0, |m, r| m | span(r.lowest_out(), r.highest_out()))
}

fn span(lo: usize, hi: usize) -> u128 {
    if lo > hi {
        return 0;
    }
    let ones = if hi - lo + 1 >= 128 { u128::MAX } else { (1u128 << (hi - lo + 1)) - 1 };
    ones << lo
}

/// The recorded properties of one operation over its domain.
#[derive(Default)]
struct Tally {
    cases: u64,
    duplicate: u64,
    lost: u64,
    ill_formed: u64,
    examples: Vec<String>,
}

impl Tally {
    fn note(&mut self, kind: &str, case: impl FnOnce() -> String) {
        if self.examples.len() < 2 {
            self.examples.push(format!("{kind}: {}", case()));
        }
    }

    /// Evaluates the properties on one case: `promised` are the positions the
    /// operation is meant to leave held, `well_formed` whether `before` is.
    fn record<R: Rec>(
        &mut self,
        before: &[R],
        well_formed: bool,
        after: &[R],
        out: &[Range<usize>],
        promised: u128,
        case: impl Fn() -> String,
    ) {
        self.cases += 1;
        let mut seen = held(before);
        let mut duplicate = false;
        for r in out.iter().filter(|r| r.start < r.end) {
            let s = span(r.start, r.end - 1);
            duplicate |= seen & s != 0;
            seen |= s;
        }
        if duplicate {
            self.duplicate += 1;
            self.note("duplicate", &case);
        }
        if promised & !held(after) != 0 {
            self.lost += 1;
            self.note("lost", &case);
        }
        if well_formed && violation(after, R::STRETCH).is_some() {
            self.ill_formed += 1;
            self.note("ill-formed", &case);
        }
    }

    fn print(&self, name: &str) {
        eprintln!(
            "fold_tests {name}: {} cases, duplicate {}, lost {}, ill-formed {}",
            self.cases, self.duplicate, self.lost, self.ill_formed
        );
        for e in &self.examples {
            eprintln!("    {e}");
        }
    }
}

fn same<R: Rec>(a: &[R], b: &[R]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.fields() == y.fields())
}

/// Which sides a family's pending extensions reach.
#[derive(Clone, Copy)]
enum Sides {
    Up,
    Down,
    Both,
}

/// Every value of one pending extension in `0..=top`.
fn values(sides: Sides, top: usize) -> Vec<(Option<usize>, Option<usize>)> {
    match sides {
        Sides::Up => (0..=top).map(|h| (None, Some(h))).collect(),
        Sides::Down => (0..=top).map(|l| (Some(l), None)).collect(),
        Sides::Both => (0..=top).flat_map(|l| (l..=top).map(move |h| (Some(l), Some(h)))).collect(),
    }
}

/// Every pending list on ascending indices of `0..len`, with at most
/// `entries` entries, each with every value in `values`; `admit` filters the
/// extensions of each run.
fn pending_lists<R: Rec>(
    runs: &[R],
    entries: usize,
    values: &[(Option<usize>, Option<usize>)],
    admit: &dyn Fn(&R, &Pending) -> bool,
) -> Vec<Vec<Pending>> {
    let mut out = Vec::new();
    for mask in 1u32..(1 << runs.len()) {
        let idx: Vec<usize> = (0..runs.len()).filter(|i| mask & (1 << i) != 0).collect();
        if idx.len() > entries {
            continue;
        }
        let mut lists: Vec<Vec<Pending>> = vec![Vec::new()];
        for &i in &idx {
            let mut next = Vec::new();
            for l in &lists {
                for &(lowest, highest) in values {
                    let p = Pending { index: i, lowest, highest };
                    if admit(&runs[i], &p) {
                        let mut l2 = l.clone();
                        l2.push(p);
                        next.push(l2);
                    }
                }
            }
            lists = next;
        }
        out.extend(lists);
    }
    out
}

/// The positions a pending list promises: for each bound that lies beyond
/// its run's outputs, every position from the run's end to the bound.
fn promised<R: RunRecord>(runs: &[R], pending: &[Pending]) -> u128 {
    let mut m = 0;
    for p in pending {
        let r = &runs[p.index];
        if let Some(h) = p.highest.filter(|&h| h > r.highest_out()) {
            m |= span(r.highest_out() + 1, h);
        }
        if let Some(l) = p.lowest.filter(|&l| l < r.lowest_out()) {
            m |= span(l, r.lowest_out() - 1);
        }
    }
    m
}

/// Whether each extension grows its run on the side the family folds and
/// keeps the run well-formed, and those bounds ascend with the index, as the
/// window ends of ascending time points do.
fn ascending_growth<R: Rec>(runs: &[R], pending: &[Pending]) -> bool {
    let grows = pending.iter().all(|p| {
        let r = &runs[p.index];
        let grows = match R::DIRECTION {
            Direction::Past => p.highest.unwrap() > r.highest_out(),
            Direction::Future => p.lowest.unwrap() < r.lowest_out(),
        };
        let mut extended = r.clone();
        if let Some(l) = p.lowest.filter(|&l| l < r.lowest_out()) {
            extended.set_lowest_out(l);
        }
        if let Some(h) = p.highest.filter(|&h| h > r.highest_out()) {
            extended.set_highest_out(h);
        }
        grows && violation(&[extended], R::STRETCH).is_none()
    });
    grows
        && pending.windows(2).all(|w| match R::DIRECTION {
            Direction::Past => w[0].highest <= w[1].highest,
            Direction::Future => w[0].lowest <= w[1].lowest,
        })
}

fn all_pendings<R: Rec>(_: &R, _: &Pending) -> bool {
    true
}

/// A SINCE extension that raises a run stays inside its alpha stretch.
fn within_stretch<R: Rec>(r: &R, p: &Pending) -> bool {
    p.highest.map_or(true, |h| h <= r.highest_out() || h <= r.seq().unwrap())
}

/// The domain of a fold or grouping comparison: field range, list length,
/// pending entries.
struct Domain {
    n: usize,
    runs: usize,
    entries: usize,
}

/// Whether the operation applies the extensions, or only groups them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Applies {
    Extensions,
    GroupingOnly,
}

type FoldResult = (Vec<Range<usize>>, bool, Vec<Pending>);

/// Runs `new` and `old` on every case of the domains and asserts that they
/// agree. Prints the tallies over all cases and over the cases whose list is
/// well-formed and whose extensions grow their runs in ascending order,
/// keeping each run well-formed.
fn compare_folds<R: Rec>(
    name: &str,
    domains: &[Domain],
    sides: Sides,
    admit: &dyn Fn(&R, &Pending) -> bool,
    applies: Applies,
    new: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
    old: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
) {
    let (mut all, mut grown) = (Tally::default(), Tally::default());
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for d in domains {
        let vals = values(sides, d.n + 1);
        for runs in lists(&records::<R>(d.n), d.runs) {
            let well_formed = violation(&runs, R::STRETCH).is_none();
            for pending in pending_lists(&runs, d.entries, &vals, admit) {
                a.clone_from(&runs);
                b.clone_from(&runs);
                let got = new(&mut a, &pending);
                let want = old(&mut b, &pending);
                assert!(
                    got == want && same(&a, &b),
                    "{name}: {runs:?} with {pending:?}\n  new {got:?} -> {a:?}\n  old {want:?} -> {b:?}"
                );
                let case = || format!("{runs:?} with {pending:?} emits {:?} -> {a:?}", got.0);
                let promise = if applies == Applies::Extensions { promised(&runs, &pending) } else { 0 };
                all.record(&runs, well_formed, &a, &got.0, promise, case);
                if well_formed && ascending_growth(&runs, &pending) {
                    grown.record(&runs, well_formed, &a, &got.0, promise, case);
                }
            }
        }
    }
    assert!(all.cases > 1000, "{name}: only {} cases", all.cases);
    all.print(name);
    grown.print(&format!("{name}, well-formed and growing in order"));
}

/// Runs `new` and `old` on every list of up to three runs with fields in
/// `0..=n` with every run of one new beta, and asserts that they agree.
/// Prints the tallies over all cases and over the cases whose list is
/// well-formed and whose beta lies outside every run's witnesses.
fn compare_inserts<R: Rec>(
    name: &str,
    n: usize,
    new: &dyn Fn(&mut Vec<R>, R) -> Vec<Range<usize>>,
    old: &dyn Fn(&mut Vec<R>, R) -> Vec<Range<usize>>,
) {
    let all_records = records::<R>(n);
    let fresh: Vec<R> = all_records.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let (mut all, mut apart) = (Tally::default(), Tally::default());
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for runs in lists(&all_records, 3) {
        let well_formed = violation(&runs, R::STRETCH).is_none();
        for b in &fresh {
            x.clone_from(&runs);
            y.clone_from(&runs);
            let got = new(&mut x, b.clone());
            let want = old(&mut y, b.clone());
            assert!(
                got == want && same(&x, &y),
                "{name}: {runs:?} with {b:?}\n  new {got:?} -> {x:?}\n  old {want:?} -> {y:?}"
            );
            let promise = span(b.lowest_out(), b.highest_out());
            let case = || format!("{runs:?} with {b:?} emits {got:?} -> {x:?}");
            all.record(&runs, well_formed, &x, &got, promise, case);
            let tp = b.witnesses().0;
            if well_formed && runs.iter().all(|r| tp < r.witnesses().0 || tp > r.witnesses().1) {
                apart.record(&runs, well_formed, &x, &got, promise, case);
            }
        }
    }
    assert!(all.cases > 1000, "{name}: only {} cases", all.cases);
    all.print(name);
    apart.print(&format!("{name}, well-formed and the beta outside every run"));
}

/// The comparison of [`compare_folds`] with every record's alpha stretch end
/// replaced by a seeded random value, which leaves the per-record bound of
/// SINCE and UNTIL: NOT SINCE and NOT UNTIL keep the field without that
/// meaning.
fn compare_folds_free_stretch<R: Rec>(
    name: &str,
    d: Domain,
    sides: Sides,
    admit: &dyn Fn(&R, &Pending) -> bool,
    new: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
    old: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
) {
    let mut lcg: u64 = 0x5eed_f01d;
    let mut next = move |m: usize| {
        lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (lcg >> 33) as usize % m
    };
    let vals = values(sides, d.n + 1);
    let mut cases = 0u64;
    for mut runs in lists(&records::<R>(d.n), d.runs) {
        for r in runs.iter_mut() {
            r.set_seq(next(d.n + 2));
        }
        for pending in pending_lists(&runs, d.entries, &vals, admit) {
            let (mut a, mut b) = (runs.clone(), runs.clone());
            let got = new(&mut a, &pending);
            let want = old(&mut b, &pending);
            assert!(got == want && same(&a, &b), "{name}: {runs:?} with {pending:?}\n  new {got:?} -> {a:?}\n  old {want:?} -> {b:?}");
            cases += 1;
        }
    }
    assert!(cases > 1000, "{name}: only {cases} cases");
}

fn ups(pending: &[Pending]) -> Vec<(usize, usize)> {
    pending.iter().map(|p| (p.index, p.highest.unwrap())).collect()
}
fn downs(pending: &[Pending]) -> Vec<(usize, usize)> {
    pending.iter().map(|p| (p.index, p.lowest.unwrap())).collect()
}
fn spans(pending: &[Pending]) -> Vec<(usize, Range<usize>)> {
    pending.iter().map(|p| (p.index, p.lowest.unwrap()..p.highest.unwrap())).collect()
}
fn triples(pending: &[Pending]) -> Vec<(usize, usize, usize)> {
    pending.iter().map(|p| (p.index, p.lowest.unwrap(), p.highest.unwrap())).collect()
}

fn fold<R: RunRecord, F: FoldRules<R>>(runs: &mut Vec<R>, pending: &[Pending]) -> FoldResult {
    let folded = fold_extend::<R, F>(runs, pending);
    (folded.emitted, folded.skipped, Vec::new())
}

/// The fold at a site that does not read whether an extension was skipped.
fn fold_unreported<R: RunRecord, F: FoldRules<R>>(runs: &mut Vec<R>, pending: &[Pending]) -> FoldResult {
    (fold_extend::<R, F>(runs, pending).emitted, false, Vec::new())
}

fn group<R: RunRecord, G: GroupRules<R>>(runs: &mut Vec<R>, pending: &[Pending]) -> FoldResult {
    let (left, out) = group_extensions::<R, G>(runs, pending);
    (out, false, left)
}

/// Grouping, then the fold, as the time updates of ONCE and EVENTUALLY do.
fn group_fold<R: RunRecord, F: FoldRules<R> + GroupRules<R>>(runs: &mut Vec<R>, pending: &[Pending]) -> FoldResult {
    (fold_grouped::<R, F>(runs, pending), false, Vec::new())
}

fn plain(v: Vec<Range<usize>>) -> FoldResult {
    (v, false, Vec::new())
}

const ONE_SIDED_OFS: &[Domain] = &[Domain { n: 6, runs: 3, entries: 3 }];
const ONE_SIDED_OFPS: &[Domain] = &[Domain { n: 4, runs: 3, entries: 3 }, Domain { n: 5, runs: 3, entries: 1 }];
const TWO_SIDED_OFS: &[Domain] = &[Domain { n: 4, runs: 3, entries: 2 }, Domain { n: 3, runs: 3, entries: 3 }];
const TWO_SIDED_OFPS: &[Domain] = &[Domain { n: 3, runs: 3, entries: 3 }, Domain { n: 4, runs: 3, entries: 1 }];

#[test]
fn once_time_folds_as_before() {
    compare_folds::<ofs::PastSat0>("ONCE [0,b] time", ONE_SIDED_OFS, Sides::Up, &all_pendings, Applies::Extensions, &fold::<_, OnceByCount>, &|r, p| {
        plain(old_once::once_time_0_b(r, ups(p)))
    });
    compare_folds::<ofs::PastSatA>("ONCE [a,b] time", TWO_SIDED_OFS, Sides::Both, &all_pendings, Applies::Extensions, &fold::<_, OnceByCount>, &|r, p| {
        plain(old_once::once_time_a_b(r, spans(p)))
    });
}

/// ONCE's fold rules before it kept the extensions of the runs a run
/// swallows: after swallowing `n` runs the fold skips the next `n - 1`
/// extensions, whichever runs they belong to.
struct OnceByCount;

impl FoldRules<ofs::PastSat0> for OnceByCount {
    type Absorb = TakeLast;
    type Other = Alone;
    const CURSOR: Cursor = Cursor::ByCount;
    const ORDER: Order = Order::OtherFirst;
}

impl FoldRules<ofs::PastSatA> for OnceByCount {
    type Absorb = TakeLast;
    type Other = Alone;
    const CURSOR: Cursor = Cursor::ByCount;
    const ORDER: Order = Order::OtherFirst;
}

impl GroupRules<ofs::PastSat0> for OnceByCount {
    type Absorb = LatestLast;
    const KEY: GroupKey = GroupKey::Equal;
}

impl GroupRules<ofs::PastSatA> for OnceByCount {
    type Absorb = TakeLast;
    const KEY: GroupKey = GroupKey::Overlapping;
}

/// ONCE's fold (`grouped`: after the grouping, as its time updates run it)
/// against its rules before it kept the swallowed runs' extensions and before
/// a two-ended run's lowering swallowed the runs below it (`OnceByCount`,
/// which the frozen loops equal, see `once_time_folds_as_before`): the two
/// are equal on every case in which no extension raises its run up to the run
/// above it or lowers it down to the run below it, since only a run that
/// swallows moves the cursor otherwise. On the cases that are well-formed and
/// grow in order, today's rules lose no position, emit none twice and leave
/// the list well-formed (asserted), where the rules before lost some.
fn compare_once_folds<R: Rec>(name: &str, domains: &[Domain], sides: Sides, grouped: bool)
where
    Once: FoldRules<R> + GroupRules<R>,
    OnceByCount: FoldRules<R> + GroupRules<R>,
{
    let run = |rules_today: bool, runs: &mut Vec<R>, pending: &[Pending]| match (grouped, rules_today) {
        (true, true) => fold_grouped::<_, Once>(runs, pending),
        (true, false) => fold_grouped::<_, OnceByCount>(runs, pending),
        (false, true) => fold_extend::<_, Once>(runs, pending).emitted,
        (false, false) => fold_extend::<_, OnceByCount>(runs, pending).emitted,
    };
    let (mut all, mut grown, mut grown_before) = (Tally::default(), Tally::default(), Tally::default());
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for d in domains {
        let vals = values(sides, d.n + 1);
        for runs in lists(&records::<R>(d.n), d.runs) {
            let well_formed = violation(&runs, R::STRETCH).is_none();
            for pending in pending_lists(&runs, d.entries, &vals, &all_pendings) {
                a.clone_from(&runs);
                b.clone_from(&runs);
                let got = run(true, &mut a, &pending);
                let before = run(false, &mut b, &pending);
                if !raises_into_the_run_above(&runs, &pending) && !lowers_into_the_run_below(&runs, &pending) {
                    assert!(
                        got == before && same(&a, &b),
                        "{name}: {runs:?} with {pending:?} meets no neighbouring run, yet\n  new {got:?} -> {a:?}\n  before {before:?} -> {b:?}"
                    );
                }
                let case = || format!("{runs:?} with {pending:?} emits {got:?} -> {a:?}");
                let promise = promised(&runs, &pending);
                all.record(&runs, well_formed, &a, &got, promise, case);
                if well_formed && ascending_growth(&runs, &pending) {
                    grown.record(&runs, well_formed, &a, &got, promise, case);
                    grown_before.record(&runs, well_formed, &b, &before, promise, || format!("{runs:?} with {pending:?} emits {before:?} -> {b:?}"));
                }
            }
        }
    }
    assert!(all.cases > 1000, "{name}: only {} cases", all.cases);
    all.print(name);
    grown.print(&format!("{name}, well-formed and growing in order"));
    grown_before.print(&format!("{name}, well-formed and growing in order, the rules before"));
    assert_eq!((grown.duplicate, grown.lost, grown.ill_formed), (0, 0, 0), "{name}: {:?}", grown.examples);
    assert!(grown_before.lost > 0, "{name}: the rules before lost no position");
}

/// Whether some extension lowers its run down to the outputs of the run
/// right below it, as that run's own extension, applied before, leaves them:
/// the cases in which a two-ended past run's lowering swallows a run.
fn lowers_into_the_run_below<R: RunRecord>(runs: &[R], pending: &[Pending]) -> bool {
    pending.iter().any(|p| match (p.lowest, p.index.checked_sub(1).and_then(|i| runs.get(i))) {
        (Some(lowest), Some(below)) => {
            let raised = pending.iter().find(|q| q.index + 1 == p.index).and_then(|q| q.highest);
            reaches(below.highest_out().max(raised.unwrap_or(0)), lowest)
        }
        _ => false,
    })
}

#[test]
fn once_folds_keep_the_extensions_of_the_runs_they_swallow() {
    compare_once_folds::<ofs::PastSat0>("ONCE [0,b] time, keeping", ONE_SIDED_OFS, Sides::Up, false);
    compare_once_folds::<ofs::PastSat0>("ONCE [0,b] time update, keeping", ONE_SIDED_OFS, Sides::Up, true);
    compare_once_folds::<ofs::PastSatA>("ONCE [a,b] time, keeping", TWO_SIDED_OFS, Sides::Both, false);
    compare_once_folds::<ofs::PastSatA>("ONCE [a,b] time update, keeping", TWO_SIDED_OFS, Sides::Both, true);
}

/// The runs of the betas at 0, 2 and 4 hold their own positions. Run 0's
/// extension to 3 swallows runs 1 and 2 (4 touches 3), and the merged run
/// holds 0 to 4. The extensions of the runs it swallowed then apply to it:
/// run 1's to 5, or, where only run 3 above them has one, run 3's own to 9.
/// The count cursor skipped the next extension after the two swallowed runs,
/// whichever run it belonged to, and lost 5 and 9.
#[test]
fn a_merged_once_run_keeps_the_extensions_of_the_runs_it_swallowed() {
    let run = |tp, lowest, highest| ofs::PastSat0 { tp, lowest, highest };
    let fields = |runs: &[ofs::PastSat0]| runs.iter().map(|r| r.fields()).collect::<Vec<_>>();
    let three = vec![run(0, 0, 0), run(2, 2, 2), run(4, 4, 4)];
    let to_3_and_5 = [Pending::up(0, 3), Pending::up(1, 5)];
    let (mut kept, mut counted) = (three.clone(), three.clone());
    assert_eq!(fold_extend::<_, Once>(&mut kept, &to_3_and_5).emitted, vec![1..2, 3..4, 5..6]);
    assert_eq!(fields(&kept), vec![[4, 0, 5, 0, 0]]);
    assert_eq!(fold_extend::<_, OnceByCount>(&mut counted, &to_3_and_5).emitted, vec![1..2, 3..4]);
    assert_eq!(fields(&counted), vec![[4, 0, 4, 0, 0]]);

    let four = vec![run(0, 0, 0), run(2, 2, 2), run(4, 4, 4), run(8, 8, 8)];
    let to_4_and_9 = [Pending::up(0, 4), Pending::up(3, 9)];
    let (mut kept, mut counted) = (four.clone(), four);
    assert_eq!(fold_extend::<_, Once>(&mut kept, &to_4_and_9).emitted, vec![1..2, 3..4, 9..10]);
    assert_eq!(fields(&kept), vec![[4, 0, 4, 0, 0], [8, 8, 9, 0, 0]]);
    assert_eq!(fold_extend::<_, OnceByCount>(&mut counted, &to_4_and_9).emitted, vec![1..2, 3..4]);

    let mut every = three;
    let out = fold_extend::<_, Once>(&mut every, &[Pending::up(0, 3), Pending::up(1, 5), Pending::up(2, 6)]).emitted;
    assert_eq!(out, vec![1..2, 3..4, 5..6, 6..7]);
    assert_eq!(fields(&every), vec![[4, 0, 6, 0, 0]]);
}

/// ONCE `[0, b]`'s fold as it was before it kept the latest last witness of
/// the runs it merges, as its grouping does: it took the swallowed run's.
struct OnceTakingLast;

impl FoldRules<ofs::PastSat0> for OnceTakingLast {
    type Absorb = TakeLast;
    type Other = Alone;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherFirst;
}

impl GroupRules<ofs::PastSat0> for OnceTakingLast {
    type Absorb = LatestLast;
    const KEY: GroupKey = GroupKey::Equal;
}

/// ONCE `[0, b]`'s fold, alone and after the grouping, equals its rule before
/// (`OnceTakingLast`) on every list of up to three runs with fields in
/// `0..=6` (their keys ascend) and every list of up to three pending
/// extensions: a run swallows only runs above it, whose last witness is the
/// later.
#[test]
fn a_merged_once_run_keeps_the_latest_last_witness() {
    let mut cases = 0u64;
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for d in ONE_SIDED_OFS {
        let vals = values(Sides::Up, d.n + 1);
        for runs in lists(&records::<ofs::PastSat0>(d.n), d.runs) {
            for pending in pending_lists(&runs, d.entries, &vals, &all_pendings) {
                for grouped in [false, true] {
                    cases += 1;
                    a.clone_from(&runs);
                    b.clone_from(&runs);
                    let (got, before) = if grouped {
                        (fold_grouped::<_, Once>(&mut a, &pending), fold_grouped::<_, OnceTakingLast>(&mut b, &pending))
                    } else {
                        (fold_extend::<_, Once>(&mut a, &pending).emitted, fold_extend::<_, OnceTakingLast>(&mut b, &pending).emitted)
                    };
                    assert!(got == before && same(&a, &b), "{runs:?} with {pending:?}\n  now {got:?} -> {a:?}\n  before {before:?} -> {b:?}");
                }
            }
        }
    }
    assert!(cases > 1_000_000, "only {cases} cases");
}

#[test]
fn eventually_time_folds_as_before() {
    compare_folds::<ofs::FutureSat0>("EVENTUALLY [0,b] time", ONE_SIDED_OFS, Sides::Down, &all_pendings, Applies::Extensions, &fold::<_, Eventually>, &|r, p| {
        plain(old_once::eventually_time_0_b(r, downs(p)))
    });
    compare_folds::<ofs::FutureSatA>("EVENTUALLY [a,b] time", TWO_SIDED_OFS, Sides::Both, &all_pendings, Applies::Extensions, &fold::<_, EventuallyRaisingAlone>, &|r, p| {
        plain(old_once::eventually_time_a_b(r, spans(p)))
    });
}

/// EVENTUALLY's fold rules with a window from a above 0 before a raise
/// swallowed the runs above it: every run raises alone, and the extensions
/// apply in turn.
struct EventuallyRaisingAlone;

impl FoldRules<ofs::FutureSatA> for EventuallyRaisingAlone {
    type Absorb = TakeFirst;
    type Other = Alone;
    const CURSOR: Cursor = Cursor::Step;
    const ORDER: Order = Order::OtherLastUnlessFolding;
}

impl GroupRules<ofs::FutureSatA> for EventuallyRaisingAlone {
    type Absorb = TakeLast;
    const KEY: GroupKey = GroupKey::Overlapping;
}

/// EVENTUALLY's fold with a window from a above 0 (`grouped`: after the
/// grouping, as its time updates run it) against its rules before a raise
/// swallowed the runs above it (`EventuallyRaisingAlone`, which the frozen
/// loop equals, see `eventually_time_folds_as_before`): the two are equal on
/// every case in which no extension raises its run up to the run above it.
/// On the cases that are well-formed and grow in order, today's rules emit no
/// position twice, lose none and leave the list well-formed (asserted); the
/// rules before emitted positions twice there.
fn compare_eventually_folds(name: &str, grouped: bool) {
    let run = |rules_today: bool, runs: &mut Vec<ofs::FutureSatA>, pending: &[Pending]| match (grouped, rules_today) {
        (true, true) => fold_grouped::<_, Eventually>(runs, pending),
        (true, false) => fold_grouped::<_, EventuallyRaisingAlone>(runs, pending),
        (false, true) => fold_extend::<_, Eventually>(runs, pending).emitted,
        (false, false) => fold_extend::<_, EventuallyRaisingAlone>(runs, pending).emitted,
    };
    let (mut all, mut grown, mut grown_alone) = (Tally::default(), Tally::default(), Tally::default());
    let (mut raised, mut grown_raised) = (0u64, 0u64);
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for d in TWO_SIDED_OFS {
        let vals = values(Sides::Both, d.n + 1);
        for runs in lists(&records::<ofs::FutureSatA>(d.n), d.runs) {
            let well_formed = violation(&runs, Stretch::Unused).is_none();
            for pending in pending_lists(&runs, d.entries, &vals, &all_pendings) {
                a.clone_from(&runs);
                b.clone_from(&runs);
                let got = run(true, &mut a, &pending);
                let alone = run(false, &mut b, &pending);
                let raises = raises_into_the_run_above(&runs, &pending);
                if raises {
                    raised += 1;
                } else {
                    assert!(
                        got == alone && same(&a, &b),
                        "{name}: {runs:?} with {pending:?} raises no run into the run above, yet\n  new {got:?} -> {a:?}\n  alone {alone:?} -> {b:?}"
                    );
                }
                let case = || format!("{runs:?} with {pending:?} emits {got:?} -> {a:?}");
                let promise = promised(&runs, &pending);
                all.record(&runs, well_formed, &a, &got, promise, case);
                if well_formed && ascending_growth(&runs, &pending) {
                    grown.record(&runs, well_formed, &a, &got, promise, case);
                    grown_alone.record(&runs, well_formed, &b, &alone, promise, || format!("{runs:?} with {pending:?} emits {alone:?} -> {b:?}"));
                    grown_raised += u64::from(raises);
                }
            }
        }
    }
    assert!(all.cases > 1000 && grown_raised > 0, "{name}: only {} cases, {grown_raised} of them grown with a raise into the run above", all.cases);
    all.print(name);
    grown.print(&format!("{name}, well-formed and growing in order"));
    grown_alone.print(&format!("{name}, well-formed and growing in order, every run raising alone"));
    eprintln!("fold_tests {name}: a raise reached the run above in {raised} cases, {grown_raised} of them grown in order");
    assert_eq!((grown.duplicate, grown.lost, grown.ill_formed), (0, 0, 0), "{name}: {:?}", grown.examples);
    assert!(grown_alone.duplicate > 0, "{name}: the runs raising alone emitted no position twice");
}

#[test]
fn eventually_raises_swallow_the_runs_above_them() {
    compare_eventually_folds("EVENTUALLY [a,b] time, raising", false);
    compare_eventually_folds("EVENTUALLY [a,b] time update, raising", true);
}

/// The time update that printed a verdict twice: a beta at 11 placed from
/// its timestamp's bounds holds position 7, the beta at 13 above it holds
/// position 10; 11's own timestamp then raises its run to 10. Today the run
/// swallows the one above and emits 8 and 9 only; raising alone emitted 10
/// again.
#[test]
fn a_raised_eventually_run_swallows_the_run_above_it() {
    let run = |lowest_tp, highest_tp, lowest, highest| ofs::FutureSatA { lowest_tp, highest_tp, lowest, highest };
    let two = vec![run(11, 11, 7, 7), run(13, 13, 10, 10)];
    let raise_to_10 = [Pending::both(0, 7, 10)];
    let (mut merged, mut alone) = (two.clone(), two);
    assert_eq!(fold_grouped::<_, Eventually>(&mut merged, &raise_to_10), vec![8..10]);
    assert_eq!(merged.iter().map(|r| r.fields()).collect::<Vec<_>>(), vec![[11, 13, 7, 10, 0]]);
    assert_eq!(fold_grouped::<_, EventuallyRaisingAlone>(&mut alone, &raise_to_10), vec![8..11]);
}

#[test]
fn once_and_eventually_groups_merge_as_before() {
    compare_folds::<ofs::PastSat0>("ONCE [0,b] grouping", ONE_SIDED_OFS, Sides::Up, &all_pendings, Applies::GroupingOnly, &group::<_, Once>, &|r, p| {
        let (left, out) = old_once::compress_updates_0b(ups(p), r);
        (out, false, left.into_iter().map(|(i, h)| Pending::up(i, h)).collect())
    });
    compare_folds::<ofs::FutureSat0>("EVENTUALLY [0,b] grouping", ONE_SIDED_OFS, Sides::Down, &all_pendings, Applies::GroupingOnly, &group::<_, Eventually>, &|r, p| {
        let (left, out) = old_once::compress_updates_0b(downs(p), r);
        (out, false, left.into_iter().map(|(i, l)| Pending::down(i, l)).collect())
    });
    compare_folds::<ofs::PastSatA>("ONCE [a,b] grouping", TWO_SIDED_OFS, Sides::Both, &all_pendings, Applies::GroupingOnly, &group::<_, Once>, &|r, p| {
        let (left, out) = old_once::compress_updates_ab(spans(p), r);
        (out, false, left.into_iter().map(|(i, s)| Pending::both(i, s.start, s.end)).collect())
    });
    compare_folds::<ofs::FutureSatA>("EVENTUALLY [a,b] grouping", TWO_SIDED_OFS, Sides::Both, &all_pendings, Applies::GroupingOnly, &group::<_, Eventually>, &|r, p| {
        let (left, out) = old_once::compress_updates_ab(spans(p), r);
        (out, false, left.into_iter().map(|(i, s)| Pending::both(i, s.start, s.end)).collect())
    });
}

#[test]
fn once_and_eventually_time_updates_as_before() {
    compare_folds::<ofs::PastSat0>("ONCE [0,b] time update", ONE_SIDED_OFS, Sides::Up, &all_pendings, Applies::Extensions, &group_fold::<_, OnceByCount>, &|r, p| {
        let (left, mut grouped) = old_once::compress_updates_0b(ups(p), r);
        let mut out = old_once::once_time_0_b(r, left);
        out.append(&mut grouped);
        plain(out)
    });
    compare_folds::<ofs::PastSatA>("ONCE [a,b] time update", TWO_SIDED_OFS, Sides::Both, &all_pendings, Applies::Extensions, &group_fold::<_, OnceByCount>, &|r, p| {
        let (left, mut grouped) = old_once::compress_updates_ab(spans(p), r);
        let mut out = old_once::once_time_a_b(r, left);
        out.append(&mut grouped);
        plain(out)
    });
    compare_folds::<ofs::FutureSat0>("EVENTUALLY [0,b] time update", ONE_SIDED_OFS, Sides::Down, &all_pendings, Applies::Extensions, &group_fold::<_, Eventually>, &|r, p| {
        let (left, mut grouped) = old_once::compress_updates_0b(downs(p), r);
        let mut out = old_once::eventually_time_0_b(r, left);
        out.append(&mut grouped);
        plain(out)
    });
    compare_folds::<ofs::FutureSatA>("EVENTUALLY [a,b] time update", TWO_SIDED_OFS, Sides::Both, &all_pendings, Applies::Extensions, &group_fold::<_, EventuallyRaisingAlone>, &|r, p| {
        let (left, mut grouped) = old_once::compress_updates_ab(spans(p), r);
        let mut out = old_once::eventually_time_a_b(r, left);
        out.append(&mut grouped);
        plain(out)
    });
}

/// SINCE's fold rules one change at a time. The frozen loops: the cursor
/// that skips the extensions of the runs a run swallows (it reports when it
/// does), and every run lowering alone.
struct SinceSkipping;
/// The same for SINCE's time updates with a lower bound above 0.
struct SinceTimeSkipping;
/// The cursor that keeps those extensions, every run still lowering alone.
struct SinceKeepingAlone;
/// The same for the time updates.
struct SinceTimeKeepingAlone;

macro_rules! since_rules {
    ($rules:ty, $record:ty, $cursor:expr, $order:expr) => {
        impl FoldRules<$record> for $rules {
            type Absorb = TakeLastFarthestStretch;
            type Other = Alone;
            const CURSOR: Cursor = $cursor;
            const ORDER: Order = $order;
        }
    };
}
since_rules!(SinceSkipping, ofps::PastSat0, Cursor::ByIndex, Order::OtherFirst);
since_rules!(SinceSkipping, ofps::PastSatA, Cursor::ByIndex, Order::OtherFirst);
since_rules!(SinceTimeSkipping, ofps::PastSatA, Cursor::ByIndex, Order::OtherAfterFold);
since_rules!(SinceKeepingAlone, ofps::PastSatA, Cursor::Keep, Order::OtherFirst);
since_rules!(SinceTimeKeepingAlone, ofps::PastSatA, Cursor::Keep, Order::OtherAfterFold);

/// SINCE's fold against the frozen loop, one rule change at a time: the
/// frozen loop is the skipping cursor (`skipping`) on every case; keeping the
/// extensions of swallowed runs (`kept_alone`) changes nothing where nothing
/// was skipped; letting a two-ended run's lowering swallow the runs below it
/// (`new`, today's rules) changes nothing where it swallows none (the lists
/// keep the same length; for the 0-shapes, which never lower, `kept_alone`
/// is `new`). On the cases that are well-formed and grow in order, today's
/// rules emit no position twice (`novel_output`), lose none and leave the
/// list well-formed (asserted).
#[allow(clippy::too_many_arguments)]
fn compare_since_folds<R: Rec>(
    name: &str,
    domains: &[Domain],
    sides: Sides,
    admit: &dyn Fn(&R, &Pending) -> bool,
    new: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
    kept_alone: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
    skipping: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
    old: &dyn Fn(&mut Vec<R>, &[Pending]) -> FoldResult,
) {
    let (mut all, mut grown) = (Tally::default(), Tally::default());
    let (mut kept, mut lowered) = (0u64, 0u64);
    let (mut a, mut k, mut b, mut c) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for d in domains {
        let vals = values(sides, d.n + 1);
        for runs in lists(&records::<R>(d.n), d.runs) {
            let well_formed = violation(&runs, R::STRETCH).is_none();
            for pending in pending_lists(&runs, d.entries, &vals, admit) {
                a.clone_from(&runs);
                k.clone_from(&runs);
                b.clone_from(&runs);
                c.clone_from(&runs);
                let got = new(&mut a, &pending);
                let keep = kept_alone(&mut k, &pending);
                let skip = skipping(&mut b, &pending);
                let want = old(&mut c, &pending);
                assert!(
                    skip.0 == want.0 && same(&b, &c),
                    "{name}: the frozen loop is not the skipping cursor on {runs:?} with {pending:?}\n  skipping {skip:?} -> {b:?}\n  old {want:?} -> {c:?}"
                );
                if skip.1 {
                    kept += 1;
                } else {
                    assert!(
                        keep.0 == want.0 && same(&k, &c),
                        "{name}: {runs:?} with {pending:?} skips nothing, yet\n  kept {keep:?} -> {k:?}\n  old {want:?} -> {c:?}"
                    );
                }
                if a.len() == k.len() {
                    assert!(
                        got.0 == keep.0 && same(&a, &k),
                        "{name}: {runs:?} with {pending:?} lowers into no run, yet\n  new {got:?} -> {a:?}\n  kept {keep:?} -> {k:?}"
                    );
                } else {
                    assert!(a.len() < k.len(), "{name}: {runs:?} with {pending:?}");
                    lowered += 1;
                }
                let case = || format!("{runs:?} with {pending:?} emits {:?} -> {a:?}", got.0);
                let promise = promised(&runs, &pending);
                all.record(&runs, well_formed, &a, &got.0, promise, case);
                if well_formed && ascending_growth(&runs, &pending) {
                    grown.record(&runs, well_formed, &a, &got.0, promise, case);
                }
            }
        }
    }
    assert!(all.cases > 1000 && kept > 0, "{name}: only {} cases, {kept} with a skipped extension", all.cases);
    all.print(name);
    grown.print(&format!("{name}, well-formed and growing in order"));
    eprintln!("fold_tests {name}: the old cursor skipped an extension in {kept} cases, a lowering swallowed a run in {lowered}");
    assert_eq!((grown.duplicate, grown.lost, grown.ill_formed), (0, 0, 0), "{name}: {:?}", grown.examples);
}

#[test]
fn since_folds_keep_swallowed_extensions_and_lowerings_swallow_the_runs_below() {
    compare_since_folds::<ofps::PastSat0>(
        "SINCE [0,*] alpha",
        ONE_SIDED_OFPS,
        Sides::Up,
        &within_stretch,
        &fold_unreported::<_, Since>,
        &fold_unreported::<_, Since>,
        &fold::<_, SinceSkipping>,
        &|r, p| plain(old_since::perform_alpha_merge_updates_0(r, ups(p))),
    );
    compare_since_folds::<ofps::PastSat0>(
        "SINCE [0,b] time",
        ONE_SIDED_OFPS,
        Sides::Up,
        &within_stretch,
        &fold_unreported::<_, Since>,
        &fold_unreported::<_, Since>,
        &fold::<_, SinceSkipping>,
        &|r, p| plain(old_since::since_time_0_b(r, ups(p))),
    );
    compare_since_folds::<ofps::PastSatA>(
        "SINCE [a,*] alpha",
        TWO_SIDED_OFPS,
        Sides::Both,
        &within_stretch,
        &fold_unreported::<_, Since>,
        &fold_unreported::<_, SinceKeepingAlone>,
        &fold::<_, SinceSkipping>,
        &|r, p| plain(old_since::perform_alpha_updates_a(r, triples(p))),
    );
    compare_since_folds::<ofps::PastSatA>(
        "SINCE [a,*] time",
        TWO_SIDED_OFPS,
        Sides::Both,
        &within_stretch,
        &fold_unreported::<_, SinceTime>,
        &fold_unreported::<_, SinceTimeKeepingAlone>,
        &fold::<_, SinceTimeSkipping>,
        &|r, p| plain(old_since::perform_time_updates_a(r, spans(p))),
    );
}

#[test]
fn since_groups_merge_as_before() {
    compare_folds::<ofps::PastSatA>("SINCE [a,*] grouping", TWO_SIDED_OFPS, Sides::Both, &within_stretch, Applies::GroupingOnly, &group::<_, SinceTime>, &|r, p| {
        let (left, out) = old_since::compressed_updates_past_ab(triples(p), r);
        (out, false, left.into_iter().map(|(i, s)| Pending::both(i, s.start, s.end)).collect())
    });
}

/// The recorded counterexample of the skipping cursor: run 0 reaches run 1
/// and swallows it, and run 1's own extension then reaches one further.
#[test]
fn a_merged_since_run_takes_the_extension_of_the_run_it_swallowed() {
    let runs = vec![
        ofps::PastSat0 { tp: 0, lowest_out: 0, seq: 1, highest_out: 0 },
        ofps::PastSat0 { tp: 2, lowest_out: 2, seq: 3, highest_out: 2 },
    ];
    let pending = [Pending::up(0, 1), Pending::up(1, 3)];
    let (mut kept, mut frozen) = (runs.clone(), runs);
    let out = fold_extend::<_, Since>(&mut kept, &pending).emitted;
    assert_eq!(out, vec![1..2, 3..4]);
    assert_eq!(kept.iter().map(|r| r.fields()).collect::<Vec<_>>(), vec![[2, 0, 3, 3, 0]]);
    assert_eq!(old_since::perform_alpha_merge_updates_0(&mut frozen, ups(&pending)), vec![1..2]);
    assert_eq!(frozen[0].highest_out, 2, "the frozen loop never emits position 3");

    // Two-ended runs: the kept extension lowers nothing (the merged run
    // starts below it), and its raise reaches a third run, which the merged
    // run swallows in turn; the frozen loop leaves positions 4 and 5 out.
    let runs = vec![
        ofps::PastSatA { prev_tp: 0, current_tp: 0, lowest_out: 1, seq: 8, highest_out: 1 },
        ofps::PastSatA { prev_tp: 2, current_tp: 2, lowest_out: 3, seq: 8, highest_out: 3 },
        ofps::PastSatA { prev_tp: 4, current_tp: 4, lowest_out: 6, seq: 8, highest_out: 6 },
    ];
    for time in [false, true] {
        let mut kept = runs.clone();
        let pending = [Pending::both(0, 1, 2), Pending::both(1, 3, 5)];
        let out = if time {
            fold_extend::<_, SinceTime>(&mut kept, &pending).emitted
        } else {
            fold_extend::<_, Since>(&mut kept, &pending).emitted
        };
        assert_eq!(out, vec![2..3, 4..6], "time update: {time}");
        assert_eq!(kept.iter().map(|r| r.fields()).collect::<Vec<_>>(), vec![[0, 4, 1, 8, 6]]);
    }
}

/// A time update that lowers a two-ended SINCE run onto the run below it:
/// the positions up to that run's end are already emitted, so nothing below
/// it comes out again, and the two runs become one. A lowering that stops
/// short of the run below emits exactly the gap.
#[test]
fn a_lowered_since_run_swallows_the_run_below_it() {
    let mut runs = vec![
        ofps::PastSatA { prev_tp: 20, current_tp: 21, lowest_out: 23, seq: 45, highest_out: 33 },
        ofps::PastSatA { prev_tp: 30, current_tp: 31, lowest_out: 34, seq: 45, highest_out: 40 },
    ];
    let out = fold_extend::<_, SinceTime>(&mut runs, &[Pending::both(1, 33, 40)]).emitted;
    assert!(out.iter().all(|r| r.is_empty()), "re-emitted {out:?}");
    assert_eq!(runs.iter().map(|r| r.fields()).collect::<Vec<_>>(), vec![[20, 31, 23, 45, 40]]);

    let mut runs = vec![
        ofps::PastSatA { prev_tp: 8, current_tp: 8, lowest_out: 10, seq: 30, highest_out: 12 },
        ofps::PastSatA { prev_tp: 13, current_tp: 14, lowest_out: 20, seq: 30, highest_out: 25 },
    ];
    assert_eq!(fold_extend::<_, SinceTime>(&mut runs, &[Pending::both(1, 15, 25)]).emitted, vec![15..20]);
    assert_eq!(runs.len(), 2);
}

#[test]
fn not_since_folds_as_before() {
    compare_folds::<ofps::PastSat0>("NOT SINCE [0,*]", ONE_SIDED_OFPS, Sides::Up, &all_pendings, Applies::Extensions, &fold::<_, NotSince>, &|r, p| {
        let (out, dropped) = old_since::update_loop_neg_0(r, ups(p));
        (out, dropped, Vec::new())
    });
    compare_folds::<ofps::PastSatA>("NOT SINCE [a,*]", TWO_SIDED_OFPS, Sides::Both, &all_pendings, Applies::Extensions, &fold::<_, NotSince>, &|r, p| {
        let (out, dropped) = old_since::update_loop_a(r, triples(p));
        (out, dropped, Vec::new())
    });
}

/// UNTIL's fold rules with a window from a above 0 before a raise swallowed
/// the runs above it: every run raises alone, and the extensions apply in
/// turn.
struct UntilRaisingAlone;

impl FoldRules<ofps::FutureSatA> for UntilRaisingAlone {
    type Absorb = EarliestFirstTakeStretch;
    type Other = Alone;
    const CURSOR: Cursor = Cursor::Step;
    const ORDER: Order = Order::OtherFirst;
}

/// Whether some extension raises its run up to the outputs of the run right
/// above it in `runs`. An extension changes its own run and the runs below
/// it, never those above, so while no raise has swallowed a run each
/// extension finds the run above its own as `runs` holds it: these are the
/// cases in which UNTIL's raise swallows a run.
fn raises_into_the_run_above<R: RunRecord>(runs: &[R], pending: &[Pending]) -> bool {
    pending.iter().any(|p| match (p.highest, runs.get(p.index + 1)) {
        (Some(highest), Some(above)) => reaches(highest, above.lowest_out()),
        _ => false,
    })
}

/// Whether the alpha stretch starts of `runs` ascend along the list, as the
/// alpha runs give them: a later run's stretch that started lower would hold
/// the time point right below an earlier run's stretch start, and that
/// stretch would start lower too.
fn stretches_ascend(runs: &[ofps::FutureSatA]) -> bool {
    runs.windows(2).all(|w| w[0].seq <= w[1].seq)
}

/// UNTIL's fold with a window from a above 0 against its rules before a raise
/// swallowed the runs above it (`UntilRaisingAlone`, which the frozen loop
/// equals, see `until_folds_as_before`): the two are equal on every case in
/// which no extension raises its run up to the run above it, the only cases
/// the change concerns. On the cases that are well-formed, whose alpha
/// stretch starts ascend along the list and that grow in order, today's rules
/// emit no position twice, lose none and leave the list well-formed
/// (asserted); some of those raise a run into the run above it, where the
/// rules before left the two runs touching or overlapping.
fn compare_until_folds(name: &str, domains: &[Domain]) {
    let (mut all, mut grown, mut grown_alone) = (Tally::default(), Tally::default(), Tally::default());
    let (mut raised, mut grown_raised) = (0u64, 0u64);
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for d in domains {
        let vals = values(Sides::Both, d.n + 1);
        for runs in lists(&records::<ofps::FutureSatA>(d.n), d.runs) {
            let well_formed = violation(&runs, Stretch::Kept).is_none();
            for pending in pending_lists(&runs, d.entries, &vals, &all_pendings) {
                a.clone_from(&runs);
                b.clone_from(&runs);
                let got = fold_extend::<_, Until>(&mut a, &pending).emitted;
                let alone = fold_extend::<_, UntilRaisingAlone>(&mut b, &pending).emitted;
                let raises = raises_into_the_run_above(&runs, &pending);
                if raises {
                    raised += 1;
                } else {
                    assert!(
                        got == alone && same(&a, &b),
                        "{name}: {runs:?} with {pending:?} raises no run into the run above, yet\n  new {got:?} -> {a:?}\n  alone {alone:?} -> {b:?}"
                    );
                }
                let case = || format!("{runs:?} with {pending:?} emits {got:?} -> {a:?}");
                let promise = promised(&runs, &pending);
                all.record(&runs, well_formed, &a, &got, promise, case);
                if well_formed && stretches_ascend(&runs) && ascending_growth(&runs, &pending) {
                    grown.record(&runs, well_formed, &a, &got, promise, case);
                    grown_alone.record(&runs, well_formed, &b, &alone, promise, || format!("{runs:?} with {pending:?} emits {alone:?} -> {b:?}"));
                    grown_raised += u64::from(raises);
                }
            }
        }
    }
    assert!(all.cases > 1000 && grown_raised > 0, "{name}: only {} cases, {grown_raised} of them grown with a raise into the run above", all.cases);
    all.print(name);
    grown.print(&format!("{name}, well-formed, stretch starts ascending and growing in order"));
    grown_alone.print(&format!("{name}, well-formed, stretch starts ascending and growing in order, every run raising alone"));
    eprintln!("fold_tests {name}: a raise reached the run above in {raised} cases, {grown_raised} of them grown in order");
    assert_eq!((grown.duplicate, grown.lost, grown.ill_formed), (0, 0, 0), "{name}: {:?}", grown.examples);
    assert!(grown_alone.ill_formed > 0, "{name}: the runs raising alone left every grown list well-formed");
}

#[test]
fn until_raises_swallow_the_runs_above_them() {
    compare_until_folds("UNTIL [a,*]", TWO_SIDED_OFPS);
}

/// A time update that raises a two-ended UNTIL run up to the run above it:
/// the two become one, and only the gap between them is emitted. The runs of
/// the betas at 8 and 9 have emitted 6 and 8; position 7 joins the run of the
/// beta at 8, which the raise alone left touching the other. A raise onto a
/// position the run above has emitted emits nothing again, and the merged run
/// takes the extension of the run it swallowed, whose raise reaches a third
/// run, which it swallows in turn.
#[test]
fn a_raised_until_run_swallows_the_runs_above_it() {
    let run = |prev_tp, current_tp, seq, lowest_out, highest_out| ofps::FutureSatA { prev_tp, current_tp, seq, lowest_out, highest_out };
    let fields = |runs: &[ofps::FutureSatA]| runs.iter().map(|r| r.fields()).collect::<Vec<_>>();
    let touching = vec![run(8, 8, 6, 6, 6), run(9, 9, 6, 8, 8)];
    let raise_to_7 = [Pending::both(0, 7, 7)];
    let (mut merged, mut alone) = (touching.clone(), touching);
    assert_eq!(fold_extend::<_, Until>(&mut merged, &raise_to_7).emitted, vec![7..8]);
    assert_eq!(fields(&merged), vec![[8, 9, 6, 6, 8]]);
    assert_eq!(fold_extend::<_, UntilRaisingAlone>(&mut alone, &raise_to_7).emitted, vec![7..8]);
    assert_eq!(violation(&alone, Stretch::Kept).as_deref(), Some("runs 0 and 1: outputs [6, 7] and [8, 8] overlap or touch"));

    let mut runs = vec![run(8, 8, 5, 5, 7), run(9, 9, 5, 8, 8)];
    let out = fold_extend::<_, Until>(&mut runs, &[Pending::both(0, 8, 8)]).emitted;
    assert!(out.iter().all(|r| r.is_empty()), "re-emitted {out:?}");
    assert_eq!(fields(&runs), vec![[8, 9, 5, 5, 8]]);

    let mut runs = vec![run(2, 2, 0, 1, 1), run(5, 5, 0, 3, 3), run(9, 9, 0, 6, 7)];
    let out = fold_extend::<_, Until>(&mut runs, &[Pending::both(0, 1, 2), Pending::both(1, 3, 5)]).emitted;
    assert_eq!(out, vec![2..3, 4..6]);
    assert_eq!(fields(&runs), vec![[2, 9, 0, 1, 7]]);
}

#[test]
fn until_folds_as_before() {
    compare_folds::<ofps::FutureSat0>("UNTIL [0,*] alpha", ONE_SIDED_OFPS, Sides::Down, &all_pendings, Applies::Extensions, &fold::<_, Until>, &|r, p| {
        plain(old_until::perform_alpha_merge_updates_0(r, downs(p)))
    });
    compare_folds::<ofps::FutureSat0>("UNTIL [0,b] time", ONE_SIDED_OFPS, Sides::Down, &all_pendings, Applies::Extensions, &fold::<_, Until>, &|r, p| {
        plain(old_until::until_time_0_b(r, downs(p)))
    });
    compare_folds::<ofps::FutureSatA>("UNTIL [a,*]", TWO_SIDED_OFPS, Sides::Both, &all_pendings, Applies::Extensions, &fold::<_, UntilRaisingAlone>, &|r, p| {
        plain(old_until::perform_time_updates_a(r, spans(p)))
    });
    compare_folds::<ofps::FutureSatA>("UNTIL [a,*] grouping", TWO_SIDED_OFPS, Sides::Both, &all_pendings, Applies::GroupingOnly, &group::<_, Until>, &|r, p| {
        let (left, out) = old_until::compressed_updates_future_ab(triples(p), r);
        (out, false, left.into_iter().map(|(i, s)| Pending::both(i, s.start, s.end)).collect())
    });
}

#[test]
fn not_until_folds_as_before() {
    compare_folds::<ofps::FutureSat0>("NOT UNTIL [0,*]", ONE_SIDED_OFPS, Sides::Down, &all_pendings, Applies::Extensions, &fold::<_, NotUntil>, &|r, p| {
        plain(old_until::update_loop_neg_0(r, downs(p)))
    });
    compare_folds::<ofps::FutureSatA>("NOT UNTIL [a,*]", TWO_SIDED_OFPS, Sides::Both, &all_pendings, Applies::Extensions, &fold::<_, NotUntil>, &|r, p| {
        plain(old_until::update_loop_neg_a(r, triples(p)))
    });
}

/// NOT SINCE and NOT UNTIL keep a stretch field that bounds nothing, and
/// SINCE and UNTIL never read it in a fold: arbitrary values change nothing.
/// SINCE's frozen loop is compared with the skipping cursor it equals, and
/// UNTIL's with the runs raising alone; the kept extensions and the runs a
/// raise swallows go through the same steps.
#[test]
fn folds_ignore_the_stretch_bound() {
    compare_folds_free_stretch::<ofps::PastSat0>("NOT SINCE [0,*]", Domain { n: 4, runs: 3, entries: 3 }, Sides::Up, &all_pendings, &fold::<_, NotSince>, &|r, p| {
        let (out, dropped) = old_since::update_loop_neg_0(r, ups(p));
        (out, dropped, Vec::new())
    });
    compare_folds_free_stretch::<ofps::PastSatA>("NOT SINCE [a,*]", Domain { n: 3, runs: 3, entries: 3 }, Sides::Both, &all_pendings, &fold::<_, NotSince>, &|r, p| {
        let (out, dropped) = old_since::update_loop_a(r, triples(p));
        (out, dropped, Vec::new())
    });
    compare_folds_free_stretch::<ofps::PastSatA>("SINCE [a,*] time", Domain { n: 3, runs: 3, entries: 3 }, Sides::Both, &within_stretch, &fold_unreported::<_, SinceTimeSkipping>, &|r, p| {
        plain(old_since::perform_time_updates_a(r, spans(p)))
    });
    compare_folds_free_stretch::<ofps::FutureSat0>("NOT UNTIL [0,*]", Domain { n: 4, runs: 3, entries: 3 }, Sides::Down, &all_pendings, &fold::<_, NotUntil>, &|r, p| {
        plain(old_until::update_loop_neg_0(r, downs(p)))
    });
    compare_folds_free_stretch::<ofps::FutureSatA>("UNTIL [a,*]", Domain { n: 3, runs: 3, entries: 3 }, Sides::Both, &all_pendings, &fold::<_, UntilRaisingAlone>, &|r, p| {
        plain(old_until::perform_time_updates_a(r, spans(p)))
    });
}

fn insert<R: RunRecord, I: InsertRules<R>>(runs: &mut Vec<R>, new: R) -> Vec<Range<usize>> {
    insert_run::<R, I>(runs, new)
}

#[test]
fn once_inserts_as_before() {
    compare_inserts::<ofs::PastSat0>("ONCE [0,b] insert", 6, &insert::<_, Once>, &|r, b| {
        old_once::once_insert_0_b(r, b.tp, b.lowest, b.highest)
    });
    compare_inserts::<ofs::PastSatA>("ONCE [a,b] insert", 6, &insert::<_, LoweringAlone<Once>>, &|r, b| {
        old_once::once_insert_a_b(r, b.highest_tp, b.lowest, b.highest)
    });
}

/// A family's insert rules as they were before the run below the new one,
/// lowering to its first output, swallowed the runs further down that this
/// output reaches: that run lowers alone.
struct LoweringAlone<F>(PhantomData<F>);

impl<R: RunRecord, F: InsertRules<R>> InsertRules<R> for LoweringAlone<F> {
    type Absorb = F::Absorb;
    const PRED_RAISE: Emit = F::PRED_RAISE;
    const PRED_LOWERS: Lowering = F::PRED_LOWERS;
    fn admit_pred(run: &mut R, new: &R) {
        F::admit_pred(run, new);
    }
    fn admit_succ(run: &mut R, new: &R, out: &mut Vec<Range<usize>>) {
        F::admit_succ(run, new, out);
    }
    fn admit_bridge(run: &mut R, own: &R, new: &R) {
        F::admit_bridge(run, own, new);
    }
    fn lowered(run: &mut R, new: &R) {
        F::lowered(run, new);
    }
}

/// Whether the insert of `new` takes today's lowering: the run below, which
/// `new` meets, lowers to `new`'s first output down into the run right below
/// it, or `new` bridges it and the run above and starts below it (the rules
/// before did not lower a bridge).
fn insert_lowering_applies<R: RunRecord>(runs: &[R], new: &R) -> bool {
    let m = meets(runs, new);
    match (m.pred, m.succ) {
        (Some(p), None) if p > 0 => new.lowest_out() < runs[p].lowest_out() && reaches(runs[p - 1].highest_out(), new.lowest_out()),
        (Some(p), Some(_)) => new.lowest_out() < runs[p].lowest_out(),
        _ => false,
    }
}

/// A family's inserts against its rules before the run below a new beta,
/// lowering, swallowed the runs it reaches, and before a bridge lowered at
/// all (`LoweringAlone`, which the frozen loops equal): the two are equal on
/// every case in which today's lowering does not apply. On the well-formed
/// lists with the beta outside every run, today's rules emit no position
/// twice, lose none and leave the list well-formed (asserted), where the
/// rules before did each.
fn compare_lowering_inserts<R: Rec, I: InsertRules<R>>(name: &str, n: usize) {
    let all_records = records::<R>(n);
    let fresh: Vec<R> = all_records.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let (mut all, mut apart, mut apart_before) = (Tally::default(), Tally::default(), Tally::default());
    let mut swallowing = 0u64;
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for runs in lists(&all_records, 3) {
        let well_formed = violation(&runs, R::STRETCH).is_none();
        for b in &fresh {
            x.clone_from(&runs);
            y.clone_from(&runs);
            let got = insert_run::<R, I>(&mut x, b.clone());
            let before = insert_run::<R, LoweringAlone<I>>(&mut y, b.clone());
            if insert_lowering_applies(&runs, b) {
                swallowing += 1;
            } else {
                assert!(
                    got == before && same(&x, &y),
                    "{name}: {runs:?} with {b:?} lowers into no run, yet\n  new {got:?} -> {x:?}\n  before {before:?} -> {y:?}"
                );
            }
            let promise = span(b.lowest_out(), b.highest_out());
            let case = || format!("{runs:?} with {b:?} emits {got:?} -> {x:?}");
            all.record(&runs, well_formed, &x, &got, promise, case);
            let tp = b.witnesses().0;
            if well_formed && runs.iter().all(|r| tp < r.witnesses().0 || tp > r.witnesses().1) {
                apart.record(&runs, well_formed, &x, &got, promise, case);
                apart_before.record(&runs, well_formed, &y, &before, promise, || format!("{runs:?} with {b:?} emits {before:?} -> {y:?}"));
            }
        }
    }
    assert!(all.cases > 1000 && swallowing > 0, "{name}: only {} cases, {swallowing} of them swallowing", all.cases);
    all.print(name);
    apart.print(&format!("{name}, well-formed and the beta outside every run"));
    apart_before.print(&format!("{name}, well-formed and the beta outside every run, lowering alone"));
    eprintln!("fold_tests {name}: a lowering reached a run further down in {swallowing} cases");
    assert_eq!((apart.duplicate, apart.lost, apart.ill_formed), (0, 0, 0), "{name}: {:?}", apart.examples);
    assert!(apart_before.duplicate > 0 && apart_before.lost > 0, "{name}: the run lowering alone lost and doubled nothing");
}

#[test]
fn lowering_inserts_swallow_the_runs_below_them() {
    compare_lowering_inserts::<ofs::PastSatA, Once>("ONCE [a,b] insert, lowering", 6);
    compare_lowering_inserts::<ofps::PastSatA, Since>("SINCE [a,*] insert, lowering", 4);
}

/// Whether a new beta meets the run below it and not the run above it: the
/// insert lowers the run below to the new run's first output.
fn meets_only_below<R: RunRecord>(runs: &[R], new: &R) -> bool {
    let (pred, succ) = neighbours(runs, new.search_key());
    let below = pred.is_some_and(|p| runs[p].highest_out() + 1 >= new.lowest_out());
    let above = succ.is_some_and(|s| new.highest_out() + 1 >= runs[s].lowest_out());
    below && !above
}

/// An insert whose rule was changed so that a run lowered to the new run's
/// first output swallows every run further down it reaches, against the
/// frozen handler, which lowers the run met alone: the two are equal on
/// every case where the new rule swallows no further run (the lists keep the
/// same length). On the cases that are well-formed, whose beta lies outside
/// every run and meets only the run below it, the new rule emits no position
/// twice (`novel_output`), loses none and leaves the list well-formed.
fn compare_folded_inserts<R: Rec>(
    name: &str,
    n: usize,
    new: &dyn Fn(&mut Vec<R>, R) -> Vec<Range<usize>>,
    old: &dyn Fn(&mut Vec<R>, R) -> Vec<Range<usize>>,
) {
    let all_records = records::<R>(n);
    let fresh: Vec<R> = all_records.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let (mut all, mut apart, mut below) = (Tally::default(), Tally::default(), Tally::default());
    let mut changed = 0u64;
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for runs in lists(&all_records, 3) {
        let well_formed = violation(&runs, R::STRETCH).is_none();
        for b in &fresh {
            x.clone_from(&runs);
            y.clone_from(&runs);
            let got = new(&mut x, b.clone());
            let want = old(&mut y, b.clone());
            if x.len() == y.len() {
                assert!(
                    got == want && same(&x, &y),
                    "{name}: {runs:?} with {b:?} swallows no further run, yet\n  new {got:?} -> {x:?}\n  old {want:?} -> {y:?}"
                );
            } else {
                assert!(meets_only_below(&runs, b) && x.len() < y.len(), "{name}: {runs:?} with {b:?}");
                changed += 1;
            }
            let promise = span(b.lowest_out(), b.highest_out());
            let case = || format!("{runs:?} with {b:?} emits {got:?} -> {x:?}");
            all.record(&runs, well_formed, &x, &got, promise, case);
            let tp = b.witnesses().0;
            if well_formed && runs.iter().all(|r| tp < r.witnesses().0 || tp > r.witnesses().1) {
                apart.record(&runs, well_formed, &x, &got, promise, case);
                if meets_only_below(&runs, b) {
                    below.record(&runs, well_formed, &x, &got, promise, case);
                }
            }
        }
    }
    assert!(all.cases > 1000 && changed > 0, "{name}: only {} cases, {changed} changed", all.cases);
    all.print(name);
    apart.print(&format!("{name}, well-formed and the beta outside every run"));
    below.print(&format!("{name}, well-formed, the beta outside every run, meeting only the run below"));
    eprintln!("fold_tests {name}: the further runs swallowed change {changed} cases");
    assert_eq!((below.duplicate, below.lost, below.ill_formed), (0, 0, 0), "{name}: {:?}", below.examples);
}

#[test]
fn eventually_inserts_fold_every_run_they_reach_below() {
    compare_folded_inserts::<ofs::FutureSat0>("EVENTUALLY [0,b] insert", 6, &insert::<_, Eventually>, &|r, b| {
        old_once::eventually_insert_0_b(r, b.tp, b.lowest, b.highest)
    });
    compare_folded_inserts::<ofs::FutureSatA>("EVENTUALLY [a,b] insert", 6, &insert::<_, Eventually>, &|r, b| {
        old_once::eventually_insert_a_b(r, b.highest_tp, b.lowest, b.highest)
    });
}

/// EVENTUALLY [a,b]'s insert rules as they were before the run below a new
/// beta kept the later of its own last witness and the new run's: it took
/// the new run's, also when that lay lower.
struct EventuallyTakingNewWitness;

impl InsertRules<ofs::FutureSatA> for EventuallyTakingNewWitness {
    type Absorb = <Eventually as InsertRules<ofs::FutureSatA>>::Absorb;
    const PRED_RAISE: Emit = <Eventually as InsertRules<ofs::FutureSatA>>::PRED_RAISE;
    fn admit_pred(run: &mut ofs::FutureSatA, new: &ofs::FutureSatA) {
        run.highest_tp = new.highest_tp;
    }
    fn admit_succ(run: &mut ofs::FutureSatA, new: &ofs::FutureSatA, out: &mut Vec<Range<usize>>) {
        <Eventually as InsertRules<ofs::FutureSatA>>::admit_succ(run, new, out);
    }
}

/// EVENTUALLY [a,b]'s insert equals its rule before the run below kept the
/// later last witness (`EventuallyTakingNewWitness`) on every list of up to
/// three runs with fields in `0..=6`, also the ill-formed ones, and every run
/// of one new beta: the search puts the run below at a last witness below
/// the new one (at or below it when the run is alone), so the later of the
/// two is always the new run's.
#[test]
fn an_eventually_run_keeps_its_later_last_witness() {
    let all_records = records::<ofs::FutureSatA>(6);
    let fresh: Vec<_> = all_records.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let mut cases = 0u64;
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for runs in lists(&all_records, 3) {
        for b in &fresh {
            cases += 1;
            x.clone_from(&runs);
            y.clone_from(&runs);
            let got = insert_run::<_, Eventually>(&mut x, b.clone());
            let before = insert_run::<_, EventuallyTakingNewWitness>(&mut y, b.clone());
            assert!(got == before && same(&x, &y), "{runs:?} with {b:?}\n  now {got:?} -> {x:?}\n  before {before:?} -> {y:?}");
        }
    }
    assert!(cases > 1_000_000, "only {cases} cases");
}

/// The recorded counterexample of the run below lowering alone: runs at 0
/// and 2 emitted [0,0] and [2,2]; a beta at 3 reaching back to 0 meets the
/// run at 2, whose lowering reaches the run at 0. The frozen handler lowers
/// the run at 2 over it and emits position 0 again.
#[test]
fn an_eventually_run_lowered_by_a_new_beta_swallows_the_runs_it_reaches() {
    let runs = vec![ofs::FutureSat0 { tp: 0, lowest: 0, highest: 0 }, ofs::FutureSat0 { tp: 2, lowest: 2, highest: 2 }];
    let new = ofs::FutureSat0 { tp: 3, lowest: 0, highest: 3 };
    let (mut folded, mut frozen) = (runs.clone(), runs);
    assert_eq!(insert_run::<_, Eventually>(&mut folded, new.clone()), vec![1..2, 3..4]);
    assert_eq!(folded.iter().map(|r| r.fields()).collect::<Vec<_>>(), vec![[0, 0, 3, 0, 0]]);
    assert_eq!(old_once::eventually_insert_0_b(&mut frozen, new.tp, new.lowest, new.highest), vec![3..4, 0..2]);
}

/// `meets_with` answers what `meets` answers on the list with the held run
/// written in: on every list of up to three runs with fields in `0..=n`,
/// every index, every record of the domain as the held run (also one that
/// breaks the list's order) and every run of one new beta.
fn compare_meets_with<R: Rec>(name: &str, n: usize) {
    let all = records::<R>(n);
    let fresh: Vec<R> = all.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let mut cases = 0u64;
    let mut written = Vec::new();
    for runs in lists(&all, 3) {
        for at in 0..runs.len() {
            for held in &all {
                written.clone_from(&runs);
                written[at] = held.clone();
                for new in &fresh {
                    let got = meets_with(&runs, at, held, new);
                    assert_eq!(got, meets(&written, new), "{name}: {runs:?}, run {at} held as {held:?}, new {new:?}");
                    cases += 1;
                }
            }
        }
    }
    assert!(cases > 100_000, "{name}: only {cases} cases");
    eprintln!("fold_tests {name}: meets_with on {cases} cases");
}

#[test]
fn meets_with_reads_the_held_run_as_written() {
    compare_meets_with::<ofs::PastSat0>("ONCE [0,b]", 4);
    compare_meets_with::<ofs::PastSatA>("ONCE [a,b]", 3);
    compare_meets_with::<ofs::FutureSat0>("EVENTUALLY [0,b]", 4);
    compare_meets_with::<ofs::FutureSatA>("EVENTUALLY [a,b]", 3);
    compare_meets_with::<ofps::PastSat0>("SINCE [0,*]", 3);
    compare_meets_with::<ofps::PastSatA>("SINCE [a,*]", 3);
    compare_meets_with::<ofps::FutureSat0>("UNTIL [0,*]", 3);
    compare_meets_with::<ofps::FutureSatA>("UNTIL [a,*]", 3);
}

#[test]
fn since_and_until_inserts_as_before() {
    compare_inserts::<ofps::PastSat0>("SINCE [0,*] insert", 5, &insert::<_, Since>, &|r, b| old_since::insert_into_satisfactions(r, b));
    compare_inserts::<ofps::PastSatA>("SINCE [a,*] insert", 4, &insert::<_, LoweringAlone<Since>>, &|r, b| old_since::insert_into_satisfactions_a(r, b));
    compare_inserts::<ofps::FutureSat0>("UNTIL [0,*] insert", 5, &insert::<_, Until>, &|r, b| old_until::insert_into_satisfactions(r, b));
    compare_inserts::<ofps::FutureSatA>("UNTIL [a,*] insert", 4, &insert::<_, Until>, &|r, b| old_until::insert_into_satisfactions_a(r, b));
}

/// Inserts `betas` one by one and returns, per beta, the run it met alone
/// and the side that run lay on, if it met only one; asserts that no beta
/// added or swallowed a run.
fn alone_inserts<R: RunRecord + Debug, I: InsertRules<R>>(runs: &mut Vec<R>, betas: &[R]) -> Vec<Option<(usize, Branch)>> {
    betas
        .iter()
        .map(|b| {
            let alone = meets(runs, b).alone();
            let len = runs.len();
            insert_run::<R, I>(runs, b.clone());
            assert_eq!(runs.len(), len, "{b:?} added or swallowed a run");
            alone
        })
        .collect()
}

/// ONCE [a, b]: betas 3 and 4 lie at or below the last beta of the run
/// [2, 4], beta 5 above it.
fn once_betas_passing_a_run_end() -> (Vec<ofs::PastSatA>, [ofs::PastSatA; 3]) {
    let runs = vec![
        ofs::PastSatA { lowest_tp: 2, highest_tp: 4, lowest: 5, highest: 7 },
        ofs::PastSatA { lowest_tp: 9, highest_tp: 9, lowest: 12, highest: 13 },
    ];
    let betas = [
        ofs::PastSatA { lowest_tp: 3, highest_tp: 3, lowest: 5, highest: 7 },
        ofs::PastSatA { lowest_tp: 4, highest_tp: 4, lowest: 6, highest: 8 },
        ofs::PastSatA { lowest_tp: 5, highest_tp: 5, lowest: 6, highest: 9 },
    ];
    (runs, betas)
}

/// A run of betas whose every beta extends one run alone, with no lowering
/// and no swallowing, can pass from the run above it to the run below it:
/// past, once a beta lies above the run's last beta; future, as soon as a
/// beta took the run's first witness. The run of betas that extends the run
/// from one side ends there.
#[test]
fn a_run_of_alone_extensions_can_change_branch() {
    let (runs, betas) = once_betas_passing_a_run_end();
    assert_eq!(
        alone_inserts::<_, Once>(&mut runs.clone(), &betas),
        vec![Some((0, Branch::Succ)), Some((0, Branch::Succ)), Some((0, Branch::Pred))]
    );
    let held = extended::<_, Once>(&runs[0], Branch::Succ, &betas[0], &betas[1], &mut Vec::new());
    assert!(!extends_alone(&runs, 0, Branch::Succ, &held, &betas[2]));
    assert!(extends_alone(&runs, 0, Branch::Pred, &held, &betas[2]));
    // EVENTUALLY [0, b]: beta 3 lies below the run's first witness 5 and
    // becomes it, so beta 4 lies above it
    let runs = vec![ofs::FutureSat0 { tp: 5, lowest: 3, highest: 6 }, ofs::FutureSat0 { tp: 10, lowest: 10, highest: 10 }];
    let betas = [ofs::FutureSat0 { tp: 3, lowest: 3, highest: 3 }, ofs::FutureSat0 { tp: 4, lowest: 3, highest: 4 }];
    assert_eq!(
        alone_inserts::<_, Eventually>(&mut runs.clone(), &betas),
        vec![Some((0, Branch::Succ)), Some((0, Branch::Pred))]
    );
    let held = extended::<_, Eventually>(&runs[0], Branch::Succ, &betas[0], &betas[0], &mut Vec::new());
    assert!(!extends_alone(&runs, 0, Branch::Succ, &held, &betas[1]));
    assert!(extends_alone(&runs, 0, Branch::Pred, &held, &betas[1]));
}

/// Checked builds refuse a run of betas that passes from the run above it to
/// the run below it as one run that extends the run alone.
#[test]
#[should_panic(expected = "does not extend run 0 alone on Succ")]
fn a_run_of_betas_that_changes_branch_does_not_go_in_as_one() {
    let (mut runs, [first, _, last]) = once_betas_passing_a_run_end();
    extend_alone::<_, Once>(&mut runs, 0, Branch::Succ, first, last);
}

/// Checked builds refuse a run of betas whose last beta also meets the run
/// on the other side. EVENTUALLY [0, b]: beta 5 extends the run [1, 4] below
/// it alone; beta 6 then reaches both that run and the run at 7, so per
/// point it joins the two.
#[test]
#[should_panic(expected = "beta (6, 6) with outputs 3..=6 after beta (5, 5) with outputs 2..=5 does not extend run 0 alone on Pred")]
fn a_run_of_betas_whose_last_meets_the_run_above_does_not_go_in_as_one() {
    let mut runs = vec![ofs::FutureSat0 { tp: 1, lowest: 0, highest: 4 }, ofs::FutureSat0 { tp: 7, lowest: 7, highest: 7 }];
    let first = ofs::FutureSat0 { tp: 5, lowest: 2, highest: 5 };
    let last = ofs::FutureSat0 { tp: 6, lowest: 3, highest: 6 };
    let mut point = runs.clone();
    assert_eq!(meets(&point, &first).alone(), Some((0, Branch::Pred)));
    insert_run::<_, Eventually>(&mut point, first.clone());
    assert_eq!(meets(&point, &last).alone(), None);
    insert_run::<_, Eventually>(&mut point, last.clone());
    assert_eq!(point.iter().map(|r| r.fields()).collect::<Vec<_>>(), vec![[1, 0, 7, 0, 0]]);
    extend_alone::<_, Eventually>(&mut runs, 0, Branch::Pred, first, last);
}

/// Whether `next` rises over `prev`: its witnesses lie above, and no field
/// is lower.
fn rises<R: Rec>(prev: &R, next: &R) -> bool {
    next.witnesses().0 > prev.witnesses().0 && prev.fields().iter().zip(next.fields()).all(|(p, n)| *p <= n)
}

/// Whether the per-point insert of `new` into `before`, which left `after`,
/// extended run `at` alone on `branch`: `new` met that run alone on that
/// side, the run kept its first output and no run was added or swallowed.
fn extended_alone_per_point<R: RunRecord>(before: &[R], after: &[R], at: usize, branch: Branch, new: &R) -> bool {
    meets(before, new).alone() == Some((at, branch))
        && after.len() == before.len()
        && after[at].lowest_out() == before[at].lowest_out()
}

/// The runs of betas that extend one run alone, over one family's insert
/// domain, against their per-point inserts.
struct AloneRuns<'a, R> {
    name: &'a str,
    /// Every single-beta record of the domain.
    fresh: &'a [R],
    /// How many runs of betas of one to four records were compared.
    by_len: [u64; 4],
    /// How many records extend the run alone per point, but from the other
    /// side than the run of betas before them.
    side_changes: u64,
}

impl<R: Rec> AloneRuns<'_, R> {
    /// The run of betas `seq` extends run `at` of `runs` alone on `branch`,
    /// record by record: `point` is the list after its per-point inserts,
    /// which emitted `emitted`. Asserts that [`extend_alone`] leaves the same
    /// list, emits the same positions as a multiset and answers empty
    /// exactly when they do; then, for every single-beta record that rises
    /// over the last one, that [`extends_alone`] on either side, with the run
    /// as [`extended`] leaves it, answers whether the per-point insert
    /// extends the run alone on that side, and goes on with those that do on
    /// `branch`, up to four records.
    fn walk<I: InsertRules<R>>(&mut self, runs: &[R], at: usize, branch: Branch, seq: &mut Vec<R>, point: &[R], emitted: &[Range<usize>]) {
        let (name, fresh) = (self.name, self.fresh);
        let last = seq[seq.len() - 1].clone();
        let mut ranged = runs.to_vec();
        let got = extend_alone::<R, I>(&mut ranged, at, branch, seq[0].clone(), last.clone());
        assert!(
            same(&ranged, point) && emitted_multiset(&got) == emitted_multiset(emitted) && got.is_empty() == emitted.is_empty(),
            "{name}: {runs:?}, run {at} on {branch:?}, {seq:?}\n  per point {emitted:?} -> {point:?}\n  alone {got:?} -> {ranged:?}"
        );
        self.by_len[seq.len() - 1] += 1;
        if seq.len() == 4 {
            return;
        }
        let held = &ranged[at];
        let mut after = Vec::new();
        for new in fresh.iter().filter(|r| rises(&last, r)) {
            after.clear();
            after.extend_from_slice(point);
            let out = insert_run::<R, I>(&mut after, new.clone());
            for side in [Branch::Pred, Branch::Succ] {
                let per_point = extended_alone_per_point(point, &after, at, side, new);
                assert_eq!(
                    extends_alone(runs, at, side, held, new),
                    per_point,
                    "{name}: {runs:?}, run {at} held as {held:?} after {seq:?}, {new:?} on {side:?}"
                );
                if per_point && side != branch {
                    self.side_changes += 1;
                }
            }
            if extended_alone_per_point(point, &after, at, branch, new) {
                let mut more = emitted.to_vec();
                more.extend(out);
                seq.push(new.clone());
                self.walk::<I>(runs, at, branch, seq, &after, &more);
                seq.pop();
            }
        }
    }
}

/// [`extend_alone`] against the per-point inserts of [`insert_run`], under
/// one family's rules: on every list of up to three runs with fields in
/// `0..=n` (the insert domains), every run of one to four single-beta records
/// with rising fields whose records each extend one run alone on one side
/// per point. The first record's run and side come from [`meets`], and
/// [`extends_alone`] answers for the first record what the per-point insert
/// does, on every run and either side.
fn compare_alone_runs<R: Rec, I: InsertRules<R>>(name: &str, n: usize) {
    let all = records::<R>(n);
    let fresh: Vec<R> = all.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let mut c = AloneRuns { name, fresh: &fresh, by_len: [0; 4], side_changes: 0 };
    let mut after = Vec::new();
    for runs in lists(&all, 3) {
        for first in &fresh {
            after.clone_from(&runs);
            let out = insert_run::<R, I>(&mut after, first.clone());
            for at in 0..runs.len() {
                for side in [Branch::Pred, Branch::Succ] {
                    let per_point = extended_alone_per_point(&runs, &after, at, side, first);
                    assert_eq!(
                        extends_alone(&runs, at, side, &runs[at], first),
                        per_point,
                        "{name}: {runs:?}, run {at}, {first:?} on {side:?}"
                    );
                    if per_point {
                        c.walk::<I>(&runs, at, side, &mut vec![first.clone()], &after, &out);
                    }
                }
            }
        }
    }
    eprintln!("fold_tests {name}: runs of betas extending alone by length {:?}, side changes {}", c.by_len, c.side_changes);
    assert!(c.by_len.iter().all(|&k| k > 0), "{name}: {:?}", c.by_len);
}

#[test]
fn stretches_of_inserts_equal_their_per_point_inserts() {
    compare_alone_runs::<ofs::PastSat0, Once>("ONCE [0,b] alone", 6);
    compare_alone_runs::<ofs::PastSatA, Once>("ONCE [a,b] alone", 6);
    compare_alone_runs::<ofs::FutureSat0, Eventually>("EVENTUALLY [0,b] alone", 6);
    compare_alone_runs::<ofs::FutureSatA, Eventually>("EVENTUALLY [a,b] alone", 6);
    compare_alone_runs::<ofps::PastSat0, Since>("SINCE [0,*] alone", 5);
    compare_alone_runs::<ofps::PastSatA, Since>("SINCE [a,*] alone", 4);
    compare_alone_runs::<ofps::FutureSat0, Until>("UNTIL [0,*] alone", 5);
    compare_alone_runs::<ofps::FutureSatA, Until>("UNTIL [a,*] alone", 4);
}

/// A lone run of a `[0, b]` family is placed by its search key, as on a
/// longer list: one beta inserted into any list of at most one run emits no
/// position twice, loses none, and leaves a well-formed list well-formed.
fn check_lone_runs<R: Rec, I: InsertRules<R>>(name: &str, n: usize) {
    let all = records::<R>(n);
    let fresh: Vec<R> = all.iter().filter(|r| r.witnesses().0 == r.witnesses().1).cloned().collect();
    let mut t = Tally::default();
    let mut after = Vec::new();
    for runs in lists(&all, 1) {
        let well_formed = violation(&runs, R::STRETCH).is_none();
        for b in &fresh {
            after.clone_from(&runs);
            let out = insert_run::<R, I>(&mut after, b.clone());
            let promise = span(b.lowest_out(), b.highest_out());
            t.record(&runs, well_formed, &after, &out, promise, || format!("{runs:?} with {b:?} emits {out:?} -> {after:?}"));
        }
    }
    t.print(name);
    assert!(t.cases > 0 && (t.duplicate, t.lost, t.ill_formed) == (0, 0, 0), "{name}");
}

#[test]
fn a_lone_zero_start_run_is_placed_by_its_key() {
    check_lone_runs::<ofs::PastSat0, Once>("ONCE [0,b] lone run", 10);
    check_lone_runs::<ofs::FutureSat0, Eventually>("EVENTUALLY [0,b] lone run", 10);
}
