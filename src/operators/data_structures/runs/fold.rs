//! The one way a run list grows: a run takes in the positions a new beta or
//! a pending extension reaches, and swallows the neighbours those positions
//! come to overlap or touch.
//!
//! When a run's outputs grow on the side its family folds (past operators:
//! upwards, future operators: downwards), every neighbour on that side whose
//! outputs they reach is swallowed: the gap between the two is emitted, the
//! run takes the neighbour's outputs, and an [`Absorb`] rule says which of
//! the neighbour's witnesses it takes. The formal counterpart is
//! `merge_sat_into_active` with `chain_merge` (OOOMon/Temporal.thy:300-330);
//! what a merge emits is meant to be the novel part of the merged outputs
//! (`novel_output`, Temporal.thy:313-314).
//!
//! Three operations are built from it:
//! - [`insert_run`]: the run of a new beta goes in; it meets the run below
//!   it, the run above it, both, or neither;
//! - [`fold_extend`]: the runs an update selected extend in turn
//!   ([`extend_run`]), and a [`Cursor`] says which pending extensions a merge
//!   uses up;
//! - [`group_extensions`]: neighbouring pending extensions that reach into
//!   each other first merge the runs they span ([`fold_grouped`] does both).
//!
//! The rules of each family are zero-sized types implementing
//! [`InsertRules`], [`FoldRules`] and [`GroupRules`]
//! (`super::rules`). They state each family's behaviour, also where the
//! families differ.

use std::marker::PhantomData;
use std::ops::Range;

use super::record::{neighbours, Direction, RunRecord};

/// Whether positions up to `high` reach a run whose outputs start at `low`:
/// they overlap it or end right below it.
#[inline]
fn reaches(high: usize, low: usize) -> bool {
    high >= low || high.wrapping_add(1) == low
}

/// How a run takes in the witnesses of a run it swallows. The fold has
/// already given it the swallowed run's outputs.
pub trait Absorb<R> {
    fn absorb(into: &mut R, swallowed: &R);
}

/// The run's outputs reach up to `highest`: the positions this adds are
/// emitted.
#[inline]
fn raise<R: RunRecord>(run: &mut R, highest: usize, out: &mut Vec<Range<usize>>) {
    if run.highest_out() < highest {
        out.push(run.highest_out() + 1..highest + 1);
        run.set_highest_out(highest);
    }
}

/// The run's outputs reach down to `lowest`: the positions this adds are
/// emitted. Returns whether the outputs grew.
#[inline]
fn lower<R: RunRecord>(run: &mut R, lowest: usize, out: &mut Vec<Range<usize>>) -> bool {
    if lowest < run.lowest_out() {
        out.push(lowest..run.lowest_out());
        run.set_lowest_out(lowest);
        true
    } else {
        false
    }
}

/// How a run that a new run meets from above emits the positions up to the
/// new run's last output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Emit {
    /// Only the positions it adds (see [`raise`]).
    Added,
    /// Everything from its last output on, even when the new run ends at or
    /// below it: the emitted range is then empty or reversed.
    Always,
}

fn raise_by<R: RunRecord>(emit: Emit, run: &mut R, highest: usize, out: &mut Vec<Range<usize>>) {
    match emit {
        Emit::Added => raise(run, highest, out),
        Emit::Always => {
            out.push(run.highest_out() + 1..highest + 1);
            run.set_highest_out(run.highest_out().max(highest));
        }
    }
}

/// The end (excluded) of the runs above `at` that positions up to `highest`
/// reach: every next run whose outputs they reach, up to and including the
/// first that ends at or above `highest`.
fn reach_above<R: RunRecord>(runs: &[R], at: usize, highest: usize) -> usize {
    let mut end = at + 1;
    for r in &runs[at + 1..] {
        if !reaches(highest, r.lowest_out()) {
            break;
        }
        end += 1;
        if highest <= r.highest_out() {
            break;
        }
    }
    end
}

/// The first of the runs below `at` that positions down to `lowest` reach:
/// every next run below whose outputs reach them, down to and including the
/// first that starts at or below `lowest`.
fn reach_below<R: RunRecord>(runs: &[R], at: usize, lowest: usize) -> usize {
    let mut start = at;
    for (i, r) in runs[..at].iter().enumerate().rev() {
        if !reaches(r.highest_out(), lowest) {
            break;
        }
        start = i;
        if lowest >= r.lowest_out() {
            break;
        }
    }
    start
}

/// Run `at` swallows the runs `at + 1 .. end`, the nearest first, so that
/// each emitted gap starts right above the run's outputs so far: the run
/// takes the swallowed run's outputs' end and, by `A`, its witnesses.
fn merge_above<R: RunRecord, A: Absorb<R>>(runs: &mut Vec<R>, at: usize, end: usize, out: &mut Vec<Range<usize>>) {
    if end == at + 1 {
        return;
    }
    let (head, tail) = runs.split_at_mut(at + 1);
    let run = &mut head[at];
    for s in &tail[..end - at - 1] {
        out.push(run.highest_out() + 1..s.lowest_out());
        run.set_highest_out(s.highest_out());
        A::absorb(run, s);
    }
    runs.drain(at + 1..end);
}

/// Run `at` swallows the runs `start .. at`, the nearest first, so that
/// each emitted gap ends right below the run's outputs so far: the run takes
/// the swallowed run's outputs' start and, by `A`, its witnesses. Returns the
/// run's index afterwards, `start`.
fn merge_below<R: RunRecord, A: Absorb<R>>(runs: &mut Vec<R>, start: usize, at: usize, out: &mut Vec<Range<usize>>) -> usize {
    if start == at {
        return at;
    }
    let (head, tail) = runs.split_at_mut(at);
    let run = &mut tail[0];
    for p in head[start..].iter().rev() {
        out.push(p.highest_out() + 1..run.lowest_out());
        run.set_lowest_out(p.lowest_out());
        A::absorb(run, p);
    }
    runs.drain(start..at);
    start
}

/// Run `at` swallows the runs above it that positions up to `highest` reach
/// (see [`reach_above`]); returns how many.
fn absorb_above<R: RunRecord, A: Absorb<R>>(runs: &mut Vec<R>, at: usize, highest: usize, out: &mut Vec<Range<usize>>) -> usize {
    let end = reach_above(runs, at, highest);
    merge_above::<R, A>(runs, at, end, out);
    end - at - 1
}

/// Run `at` swallows the runs below it that positions down to `lowest` reach
/// (see [`reach_below`]); returns the run's index afterwards.
fn absorb_below<R: RunRecord, A: Absorb<R>>(runs: &mut Vec<R>, at: usize, lowest: usize, out: &mut Vec<Range<usize>>) -> usize {
    let start = reach_below(runs, at, lowest);
    merge_below::<R, A>(runs, start, at, out)
}

/// A pending extension of run `index`: its outputs are to reach down to
/// `lowest` and up to `highest`. A past `[0, b]` extension only grows
/// upwards and a future `[0, b]` one only downwards; an `[a, b]` one may do
/// both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pending {
    pub index: usize,
    pub lowest: Option<usize>,
    pub highest: Option<usize>,
}

impl Pending {
    /// An extension upwards to `highest`.
    pub fn up(index: usize, highest: usize) -> Pending {
        Pending { index, lowest: None, highest: Some(highest) }
    }
    /// An extension downwards to `lowest`.
    pub fn down(index: usize, lowest: usize) -> Pending {
        Pending { index, lowest: Some(lowest), highest: None }
    }
    /// An extension to `[lowest, highest]`.
    pub fn both(index: usize, lowest: usize, highest: usize) -> Pending {
        Pending { index, lowest: Some(lowest), highest: Some(highest) }
    }
}

/// Which pending extensions a run's merge uses up when the runs it swallowed
/// had their own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cursor {
    /// A run that swallowed `n` runs above it skips the next `n` pending
    /// extensions minus one: when the extensions are those of consecutive runs, the last
    /// swallowed run's extension then applies to the merged run and the
    /// others are not applied. A run that swallowed none moves on by one.
    ByCount,
    /// The pending extensions of the runs a run swallowed, matched by their
    /// index, are not applied; [`fold_extend`] reports that it skipped some.
    ByIndex,
    /// The pending extensions of the runs a run swallowed above it (those
    /// come later), matched by their index, apply to the run that swallowed
    /// them, in turn: the merged run holds every position each of them
    /// promised, and swallows whatever that reach meets.
    Keep,
    /// Every pending extension in turn. A future fold only goes downwards,
    /// into runs whose extensions were applied before.
    Step,
}

/// The order of one extension's steps. The fold side is the side the
/// family folds (past: the fold and the raise above; future: the fold and
/// the lowering below), the other side is the extension on the other end
/// (see [`OtherSide`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// The other side, then the fold side.
    OtherFirst,
    /// The fold, then the other side, then the fold side's extension.
    OtherAfterFold,
    /// The other side first when the extension swallows a run, last when it
    /// swallows none.
    OtherLastUnlessFolding,
}

/// How an extension meets the runs on the side its family does not fold
/// (past: the lowering, below the run; future: the raise, above it).
pub trait OtherSide<R> {
    /// Extends run `at` on that side to `bound`; returns the run's index
    /// afterwards and how many runs it swallowed.
    fn extend(runs: &mut Vec<R>, at: usize, bound: usize, out: &mut Vec<Range<usize>>) -> (usize, usize);
}

/// The run extends alone on that side: its outputs can come to overlap or
/// touch the neighbour's there.
pub struct Alone;

impl<R: RunRecord> OtherSide<R> for Alone {
    fn extend(runs: &mut Vec<R>, at: usize, bound: usize, out: &mut Vec<Range<usize>>) -> (usize, usize) {
        match R::DIRECTION {
            Direction::Past => {
                lower(&mut runs[at], bound, out);
            }
            Direction::Future => raise(&mut runs[at], bound, out),
        }
        (at, 0)
    }
}

/// The run swallows the neighbours its extension reaches on that side, as on
/// the side the family folds, and takes in their witnesses by `A`: what lies
/// between the two is emitted once, and no two runs are left whose outputs
/// overlap or touch.
pub struct Swallows<A>(PhantomData<A>);

impl<R: RunRecord, A: Absorb<R>> OtherSide<R> for Swallows<A> {
    fn extend(runs: &mut Vec<R>, at: usize, bound: usize, out: &mut Vec<Range<usize>>) -> (usize, usize) {
        match R::DIRECTION {
            Direction::Past => {
                let to = absorb_below::<R, A>(runs, at, bound, out);
                lower(&mut runs[to], bound, out);
                (to, at - to)
            }
            Direction::Future => {
                let n = absorb_above::<R, A>(runs, at, bound, out);
                raise(&mut runs[at], bound, out);
                (at, n)
            }
        }
    }
}

/// The rules of a family's pending extensions.
pub trait FoldRules<R> {
    /// How a run takes in the witnesses of a run it swallows on the side the
    /// family folds.
    type Absorb: Absorb<R>;
    /// How an extension meets the runs on the other side.
    type Other: OtherSide<R>;
    const CURSOR: Cursor;
    const ORDER: Order;
    /// Asserts what the family's pending extensions guarantee about `run`
    /// (checked builds).
    fn check_pending(_run: &R, _pending: &Pending) {}
}

/// Where an extended run ended up, and how many runs it swallowed below and
/// above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extended {
    pub at: usize,
    pub below: usize,
    pub above: usize,
}

/// The other side's extension of run `at` to `bound`, if it has one.
fn other_side<R: RunRecord, F: FoldRules<R>>(
    runs: &mut Vec<R>,
    at: usize,
    bound: Option<usize>,
    out: &mut Vec<Range<usize>>,
) -> (usize, usize) {
    match bound {
        Some(b) => F::Other::extend(runs, at, b, out),
        None => (at, 0),
    }
}

/// Extends run `at` to `[lowest, highest]` under `F` (see [`FoldRules`]):
/// the side the family folds swallows the runs it reaches, the other side
/// as `F::Other` says.
pub fn extend_run<R: RunRecord, F: FoldRules<R>>(
    runs: &mut Vec<R>,
    at: usize,
    lowest: Option<usize>,
    highest: Option<usize>,
    out: &mut Vec<Range<usize>>,
) -> Extended {
    match R::DIRECTION {
        Direction::Past => {
            let highest = highest.expect("a past extension reaches upwards");
            match F::ORDER {
                Order::OtherFirst => {
                    let (at, below) = other_side::<R, F>(runs, at, lowest, out);
                    let end = reach_above(runs, at, highest);
                    merge_above::<R, F::Absorb>(runs, at, end, out);
                    raise(&mut runs[at], highest, out);
                    Extended { at, below, above: end - at - 1 }
                }
                Order::OtherAfterFold => {
                    let end = reach_above(runs, at, highest);
                    merge_above::<R, F::Absorb>(runs, at, end, out);
                    let (to, below) = other_side::<R, F>(runs, at, lowest, out);
                    raise(&mut runs[to], highest, out);
                    Extended { at: to, below, above: end - at - 1 }
                }
                Order::OtherLastUnlessFolding => {
                    let end = reach_above(runs, at, highest);
                    if end == at + 1 {
                        raise(&mut runs[at], highest, out);
                        let (at, below) = other_side::<R, F>(runs, at, lowest, out);
                        Extended { at, below, above: 0 }
                    } else {
                        let (to, below) = other_side::<R, F>(runs, at, lowest, out);
                        let end = end - below;
                        merge_above::<R, F::Absorb>(runs, to, end, out);
                        raise(&mut runs[to], highest, out);
                        Extended { at: to, below, above: end - to - 1 }
                    }
                }
            }
        }
        Direction::Future => {
            let lowest = lowest.expect("a future extension reaches downwards");
            let start = reach_below(runs, at, lowest);
            let below = at - start;
            match F::ORDER {
                Order::OtherFirst => {
                    let (_, above) = other_side::<R, F>(runs, at, highest, out);
                    let to = merge_below::<R, F::Absorb>(runs, start, at, out);
                    lower(&mut runs[to], lowest, out);
                    Extended { at: to, below, above }
                }
                Order::OtherAfterFold => {
                    let to = merge_below::<R, F::Absorb>(runs, start, at, out);
                    let (_, above) = other_side::<R, F>(runs, to, highest, out);
                    lower(&mut runs[to], lowest, out);
                    Extended { at: to, below, above }
                }
                Order::OtherLastUnlessFolding => {
                    if start == at {
                        lower(&mut runs[at], lowest, out);
                        let (_, above) = other_side::<R, F>(runs, at, highest, out);
                        Extended { at, below: 0, above }
                    } else {
                        let (_, above) = other_side::<R, F>(runs, at, highest, out);
                        let to = merge_below::<R, F::Absorb>(runs, start, at, out);
                        lower(&mut runs[to], lowest, out);
                        Extended { at: to, below, above }
                    }
                }
            }
        }
    }
}

/// What [`fold_extend`] did: the positions it emitted, and whether the
/// [`Cursor`] left a swallowed run's own extension unapplied
/// ([`Cursor::ByIndex`] only).
pub struct Folded {
    pub emitted: Vec<Range<usize>>,
    pub skipped: bool,
}

/// Applies the pending extensions, in index order, under `F`.
pub fn fold_extend<R: RunRecord, F: FoldRules<R>>(runs: &mut Vec<R>, pending: &[Pending]) -> Folded {
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    assert!(
        pending.windows(2).all(|w| w[0].index < w[1].index),
        "pending extensions out of index order: {pending:?}"
    );
    let mut emitted = Vec::new();
    let mut k = 0;
    let mut removed = 0;
    let mut skipped = false;
    while k < pending.len() {
        let p = pending[k];
        let at = p.index.saturating_sub(removed);
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        F::check_pending(&runs[at], &p);
        let e = extend_run::<R, F>(runs, at, p.lowest, p.highest, &mut emitted);
        removed += e.below + e.above;
        match F::CURSOR {
            Cursor::ByCount => k += e.above.max(1),
            Cursor::ByIndex => {
                k += 1;
                while k < pending.len() && pending[k].index > p.index && pending[k].index <= p.index + e.above {
                    skipped = true;
                    k += 1;
                }
            }
            Cursor::Keep => {
                // The merged run now stands for the runs up to index
                // `covered` of the list the extensions refer to.
                let (mut at, mut covered) = (e.at, p.index + e.above);
                k += 1;
                while k < pending.len() && pending[k].index <= covered {
                    let q = pending[k];
                    #[cfg(any(test, debug_assertions, feature = "checks"))]
                    F::check_pending(&runs[at], &q);
                    let more = extend_run::<R, F>(runs, at, q.lowest, q.highest, &mut emitted);
                    removed += more.below + more.above;
                    covered += more.above;
                    at = more.at;
                    k += 1;
                }
            }
            Cursor::Step => k += 1,
        }
    }
    Folded { emitted, skipped }
}

/// Groups the pending extensions (see [`group_extensions`]), then applies
/// what is left (see [`fold_extend`]); returns the positions emitted, the
/// fold's before the grouping's.
pub fn fold_grouped<R: RunRecord, F: FoldRules<R> + GroupRules<R>>(runs: &mut Vec<R>, pending: &[Pending]) -> Vec<Range<usize>> {
    let (left, grouped) = group_extensions::<R, F>(runs, pending);
    let mut emitted = fold_extend::<R, F>(runs, &left).emitted;
    emitted.extend(grouped);
    emitted
}

/// When neighbouring pending extensions form one group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupKey {
    /// They extend to the same bounds (the `[0, b]` shapes: to the same last,
    /// or first, output).
    Equal,
    /// Each starts at or right above the group's end so far; the group then
    /// spans from its lowest start to the last member's end.
    Overlapping,
}

/// The rules of a family's grouping of pending extensions.
pub trait GroupRules<R> {
    /// How the group's first run takes in the witnesses of the runs above it.
    type Absorb: Absorb<R>;
    const KEY: GroupKey;
}

/// Groups consecutive pending extensions under `G`, and merges each group of
/// two or more into one run before any extension applies: the runs from the
/// group's first to its last member (the ones in between too) merge into one
/// run, which stays at the last member's place, and the group becomes one
/// pending extension of it. Returns the extensions left, with their indices
/// after the merges, and the positions the merges emitted.
pub fn group_extensions<R: RunRecord, G: GroupRules<R>>(
    runs: &mut Vec<R>,
    pending: &[Pending],
) -> (Vec<Pending>, Vec<Range<usize>>) {
    let mut groups: Vec<(usize, usize, Pending)> = Vec::new();
    for &p in pending {
        if let Some((_, last, value)) = groups.last_mut() {
            let joins = match G::KEY {
                GroupKey::Equal => (value.lowest, value.highest) == (p.lowest, p.highest),
                GroupKey::Overlapping => {
                    let end = value.highest.expect("an overlapping group has an end");
                    reaches(end, p.lowest.expect("an overlapping group has a start"))
                }
            };
            if joins {
                *last = p.index;
                if G::KEY == GroupKey::Overlapping {
                    value.lowest = value.lowest.min(p.lowest);
                    value.highest = p.highest;
                }
                continue;
            }
        }
        groups.push((p.index, p.index, p));
    }

    let mut left = Vec::with_capacity(groups.len());
    let mut out = Vec::new();
    let mut removed = 0;
    for (first, last, value) in groups {
        let at = first.saturating_sub(removed);
        if last > first {
            merge_above::<R, G::Absorb>(runs, at, at + (last - first) + 1, &mut out);
            removed += last - first;
        }
        left.push(Pending { index: at, ..value });
    }
    (left, out)
}

/// Whether and when a run that a new past run meets from above lowers its
/// outputs to the new run's first output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lowering {
    Never,
    BeforeRaise,
    AfterRaise,
}

/// The rules of a family's insertion of the run of a new beta. The run below
/// the new one is met when its outputs reach the new run's first output, the
/// run above when the new run's outputs reach its first one. A future run
/// that lowers to the new run's first output swallows every run further
/// down that this output reaches, as its folds do.
pub trait InsertRules<R: RunRecord> {
    /// How the run met takes in the witnesses of the runs it swallows.
    type Absorb: Absorb<R>;
    /// How the run below the new one emits up to the new run's last output.
    const PRED_RAISE: Emit;
    /// Past: whether and when the run below lowers to the new run's first
    /// output.
    const PRED_LOWERS: Lowering = Lowering::Never;
    /// The run below takes in the new run's witnesses.
    fn admit_pred(run: &mut R, new: &R);
    /// The run above takes in the new run's witnesses (past: before it raises
    /// to the new run's last output).
    fn admit_succ(run: &mut R, new: &R, out: &mut Vec<Range<usize>>);
    /// Past: the run below, which swallowed the run above, takes in the
    /// witnesses of `own`, itself before the merge, and of the new run.
    fn admit_bridge(_run: &mut R, _own: &R, _new: &R) {}
    /// Future: the run lowered its outputs to the new run's first output.
    fn lowered(_run: &mut R, _new: &R) {}
}

/// Inserts the run of a new beta under `I` (see [`InsertRules`]); returns
/// the positions emitted. A run that meets no neighbour goes in by its
/// search key and emits all its outputs.
pub fn insert_run<R: RunRecord, I: InsertRules<R>>(runs: &mut Vec<R>, new: R) -> Vec<Range<usize>> {
    let (pred, succ) = neighbours(runs, new.search_key());
    let meets_pred = pred.filter(|&p| reaches(runs[p].highest_out(), new.lowest_out()));
    let meets_succ = succ.filter(|&s| reaches(new.highest_out(), runs[s].lowest_out()));
    let mut out = Vec::new();
    match (meets_pred, meets_succ, R::DIRECTION) {
        (None, None, _) => {
            let at = if runs.is_empty() { 0 } else { succ.unwrap_or_else(|| pred.unwrap() + 1) };
            out.push(new.lowest_out()..new.highest_out() + 1);
            runs.insert(at, new);
        }
        (Some(p), None, Direction::Past) => {
            let run = &mut runs[p];
            I::admit_pred(run, &new);
            if I::PRED_LOWERS == Lowering::BeforeRaise {
                lower(run, new.lowest_out(), &mut out);
            }
            raise_by(I::PRED_RAISE, run, new.highest_out(), &mut out);
            if I::PRED_LOWERS == Lowering::AfterRaise {
                lower(run, new.lowest_out(), &mut out);
            }
        }
        (None, Some(s), Direction::Past) => {
            lower(&mut runs[s], new.lowest_out(), &mut out);
            absorb_above::<R, I::Absorb>(runs, s, new.highest_out(), &mut out);
            I::admit_succ(&mut runs[s], &new, &mut out);
            raise(&mut runs[s], new.highest_out(), &mut out);
        }
        (Some(p), Some(_), Direction::Past) => {
            let own = runs[p].clone();
            absorb_above::<R, I::Absorb>(runs, p, new.highest_out(), &mut out);
            raise(&mut runs[p], new.highest_out(), &mut out);
            I::admit_bridge(&mut runs[p], &own, &new);
        }
        (Some(p), None, Direction::Future) => {
            let at = absorb_below::<R, I::Absorb>(runs, p, new.lowest_out(), &mut out);
            let run = &mut runs[at];
            raise_by(I::PRED_RAISE, run, new.highest_out(), &mut out);
            if lower(run, new.lowest_out(), &mut out) {
                I::lowered(run, &new);
            }
            I::admit_pred(run, &new);
        }
        (None, Some(s), Direction::Future) => {
            let run = &mut runs[s];
            if lower(run, new.lowest_out(), &mut out) {
                I::lowered(run, &new);
            }
            I::admit_succ(run, &new, &mut out);
        }
        (Some(_), Some(s), Direction::Future) => {
            let at = absorb_below::<R, I::Absorb>(runs, s, new.lowest_out(), &mut out);
            let run = &mut runs[at];
            if lower(run, new.lowest_out(), &mut out) {
                I::lowered(run, &new);
            }
        }
    }
    out
}
