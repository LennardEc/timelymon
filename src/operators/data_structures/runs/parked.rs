//! Betas that wait for a timestamp.
//!
//! A beta whose window cannot be placed when it arrives is parked under its
//! time point until the timestamps that place it are known: PREVIOUS waits
//! for the timestamps of the beta's time point and of the one after it, NEXT
//! for those of the beta's time point and of the one before it, the bounded
//! ONCE and EVENTUALLY windows that start above 0 for a time point whose
//! timestamp lies certainly inside the window. A parked beta is only ever
//! probed against the timestamps known at that moment, and [`Probe`] is the
//! answer: placed, still waiting, or dead.
//!
//! The formal model keeps a parked record while its time point is alive
//! (`alive_park`, OOOMon/Temporal.thy:176, 539-543); a dead point is one no
//! timestamp can make alive again, so dropping it keeps every verdict.
//!
//! A key keeps its parked betas as runs of consecutive time points
//! ([`Parked`]), each run one entry however many betas it holds.

use std::fmt::Debug;

use crate::core::run::Run;
use crate::operators::data_structures::runs::record::{band_span, Band, BandGroup, Entry, Group, Members, Reading};

/// What the timestamps known now make of a parked time point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe<P> {
    /// The window can be placed now; `P` is what placing it needs.
    Placed(P),
    /// A timestamp still to come can place it.
    Waiting,
    /// No timestamp still to come can place it: the timestamps it reads are
    /// known, or bounded by known neighbours, and leave no time point inside
    /// its window.
    Dead,
}

/// What the members of a parked run share besides their time points; `()`
/// when they share nothing.
pub trait ParkedBound: Copy + Eq + Debug {}

impl ParkedBound for () {}

/// A decide for [`Parked::release`] and [`Parked::drop_dead`] that answers
/// for one member at a time, by `probe`: each placed run that a release
/// returns then holds one member.
pub fn one_by_one<B, P>(mut probe: impl FnMut(usize) -> Probe<P>) -> impl FnMut(Run, &mut B) -> (usize, Probe<P>) {
    move |rest, _| (rest.lo, probe(rest.lo))
}

/// The members `betas` of a parked list, all with the bound `bound`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParkedRun<B = ()> {
    pub betas: Run,
    pub bound: B,
}

impl<B: ParkedBound> ParkedRun<B> {
    /// The members `[lo, hi]` of the run, with its bound.
    fn over(&self, lo: usize, hi: usize) -> ParkedRun<B> {
        ParkedRun { betas: Run::new(lo, hi), bound: self.bound }
    }

    /// Whether `next` continues the run: its members follow right after the
    /// run's, with the same bound.
    fn continued_by(&self, next: &ParkedRun<B>) -> bool {
        self.betas.hi.checked_add(1) == Some(next.betas.lo) && self.bound == next.bound
    }
}

/// For the bands a parked run is a group of members: each member is its own
/// key and both its witnesses, and reads no alpha stretch.
impl<B: ParkedBound> BandGroup for ParkedRun<B> {
    #[inline]
    fn group(&self) -> Group {
        Group { items: self.betas, key: Reading::Own, witnesses: (Reading::Own, Reading::Own), seq: None }
    }
}

/// The parked betas of one key, ascending, each time point once, as runs. A
/// beta that arrives twice at the same time point (an operator upstream can
/// emit a position twice) is parked once: a probe answers both the same.
///
/// The runs are the maximal runs of members that follow each other in the
/// list, have consecutive time points and one bound, so each list has
/// exactly one representation.
///
/// PREVIOUS and NEXT release the members inside a band of time points
/// ([`Parked::within`]). ONCE and EVENTUALLY release by the band rule of
/// their run lists ([`Parked::band`] with [`Band::Witnesses`]), behind the
/// span: the band skips the list when it lies outside the span of the members
/// parked since the list was last empty ([`Parked::band_rejects`]), a span
/// that a leaving member does not narrow; inside that span, a band that meets
/// no member selects the last member below it or the first above it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parked<B: ParkedBound = ()> {
    runs: Vec<ParkedRun<B>>,
    /// The lowest and the highest member parked since the list was last
    /// empty; `None` exactly when the list is empty.
    span: Option<(usize, usize)>,
}

impl<B: ParkedBound> Default for Parked<B> {
    fn default() -> Self {
        Parked { runs: Vec::new(), span: None }
    }
}

impl<B: ParkedBound> Parked<B> {
    pub fn new() -> Self {
        Self::default()
    }

    /// No member waits: with no run left either, the key is finished.
    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// The first member, with its bound.
    pub fn first(&self) -> Option<(usize, B)> {
        self.runs.first().map(|r| (r.betas.lo, r.bound))
    }

    /// Every member with its bound, in list order.
    pub fn members(&self) -> impl Iterator<Item = (usize, B)> + '_ {
        self.runs.iter().flat_map(|r| (r.betas.lo..=r.betas.hi).map(move |tp| (tp, r.bound)))
    }

    /// Parks the members of `betas` with `bound`; a member that is parked
    /// already stays parked once, with its bound.
    pub fn park(&mut self, betas: Run, bound: B) {
        self.span = Some(self.span.map_or((betas.lo, betas.hi), |(lo, hi)| (lo.min(betas.lo), hi.max(betas.hi))));
        // runs[i..j] hold the members of `betas` that are parked already
        let i = self.runs.partition_point(|r| r.betas.hi < betas.lo);
        let j = self.runs.partition_point(|r| r.betas.lo <= betas.hi);
        let mut pieces = Vec::with_capacity(2 * (j - i) + 1);
        // the first member of `betas` above the runs passed so far; `None`
        // past `usize::MAX`
        let mut next = Some(betas.lo);
        for r in &self.runs[i..j] {
            if let Some(n) = next.filter(|n| *n < r.betas.lo) {
                pieces.push(ParkedRun { betas: Run::new(n, r.betas.lo - 1), bound });
            }
            pieces.push(*r);
            next = r.betas.hi.checked_add(1);
        }
        if let Some(n) = next.filter(|n| *n <= betas.hi) {
            pieces.push(ParkedRun { betas: Run::new(n, betas.hi), bound });
        }
        self.replace(i, j, pieces);
        self.changed();
    }

    /// Whether the band `[lo, hi]` skips the list (see the type).
    pub fn band_rejects(&self, lo: usize, hi: usize) -> bool {
        self.span.map_or(true, |(first, last)| hi < first || lo > last)
    }

    /// An edge such that every band starting above it skips the list: the
    /// top of the span, 0 for an empty list.
    pub fn band_edge(&self) -> usize {
        self.span.map_or(0, |(_, last)| last)
    }

    /// The members the rule `band` selects for `[lo, hi]` ([`band_span`] over
    /// the runs, which reads them member by member). The span is not read
    /// here: a caller that skips by it asks [`Parked::band_rejects`] first.
    pub fn band(&self, band: Band, lo: usize, hi: usize) -> Option<Members> {
        band_span(&self.runs, band, lo, hi)
    }

    /// The members in `[lo, hi]`.
    pub fn within(&self, lo: usize, hi: usize) -> Option<Members> {
        let first = self.runs.partition_point(|r| r.betas.hi < lo);
        let first = Entry { run: first, tp: self.runs.get(first)?.betas.lo.max(lo) };
        let last = self.runs.partition_point(|r| r.betas.lo <= hi).checked_sub(1)?;
        let last = Entry { run: last, tp: self.runs[last].betas.hi.min(hi) };
        (first <= last).then_some(Members { first, last })
    }

    /// Asks `decide` about the members `m`, in list order:
    /// `decide(rest, &mut bound)` answers for the first members of `rest`
    /// (the rest of a run, from the member it asks about), up to the member
    /// it returns, all alike, and may rewrite their bound. A placed or a dead
    /// member leaves the list, a waiting one stays, with the bound `decide`
    /// left it. Returns the placed members in list order, each answer's
    /// members with their bound and what placing them needs.
    pub fn release<P>(
        &mut self,
        m: Members,
        mut decide: impl FnMut(Run, &mut B) -> (usize, Probe<P>),
    ) -> Vec<(ParkedRun<B>, P)> {
        let mut placed = Vec::new();
        let mut kept = Vec::new();
        for at in m.runs() {
            let run = self.runs[at];
            let lo = if at == m.first.run { m.first.tp } else { run.betas.lo };
            let hi = if at == m.last.run { m.last.tp } else { run.betas.hi };
            if run.betas.lo < lo {
                kept.push(run.over(run.betas.lo, lo - 1));
            }
            Self::answers(&run, lo, hi, &mut decide, |piece, probe| match probe {
                Probe::Placed(p) => placed.push((piece, p)),
                Probe::Waiting => kept.push(piece),
                Probe::Dead => {}
            });
            if hi < run.betas.hi {
                kept.push(run.over(hi + 1, run.betas.hi));
            }
        }
        self.replace(m.first.run, m.last.run + 1, kept);
        self.changed();
        placed
    }

    /// Asks `decide` about every member, as [`Parked::release`] does, and
    /// drops the dead ones (the clean-up). Every other member stays, with the
    /// bound `decide` left it; a placed one too: the clean-up emits nothing,
    /// an update that reaches the member places it.
    pub fn drop_dead<P>(&mut self, mut decide: impl FnMut(Run, &mut B) -> (usize, Probe<P>)) {
        let mut kept = Vec::with_capacity(self.runs.len());
        for run in &self.runs {
            Self::answers(run, run.betas.lo, run.betas.hi, &mut decide, |piece, probe| {
                if !matches!(probe, Probe::Dead) {
                    kept.push(piece);
                }
            });
        }
        self.replace(0, self.runs.len(), kept);
        self.changed();
    }

    /// Asks `decide` about the members `[lo, hi]` of `run`, ascending (see
    /// [`Parked::release`]), and hands each answer to `take`: the members it
    /// answers for, with the bound it left them, and the answer.
    fn answers<P>(
        run: &ParkedRun<B>,
        lo: usize,
        hi: usize,
        decide: &mut impl FnMut(Run, &mut B) -> (usize, Probe<P>),
        mut take: impl FnMut(ParkedRun<B>, Probe<P>),
    ) {
        let mut from = lo;
        loop {
            let mut bound = run.bound;
            let (last, probe) = decide(Run::new(from, hi), &mut bound);
            assert!(from <= last && last <= hi, "an answer up to {last} for the members {from}..={hi}");
            take(ParkedRun { betas: Run::new(from, last), bound }, probe);
            if last == hi {
                return;
            }
            from = last + 1;
        }
    }

    /// Replaces `runs[i..j]` by `pieces`, which lie in list order between the
    /// runs around them, and joins the runs that then continue each other,
    /// those around the replaced ones included.
    fn replace(&mut self, i: usize, j: usize, pieces: Vec<ParkedRun<B>>) {
        let from = i.saturating_sub(1);
        let to = (j + 1).min(self.runs.len());
        let mut joined: Vec<ParkedRun<B>> = Vec::with_capacity(to - from + pieces.len());
        for run in self.runs[from..i].iter().copied().chain(pieces).chain(self.runs[j..to].iter().copied()) {
            match joined.last_mut() {
                Some(last) if last.continued_by(&run) => last.betas.hi = run.betas.hi,
                _ => joined.push(run),
            }
        }
        self.runs.splice(from..to, joined);
    }

    /// Ends every change: a list left empty forgets its span, then the
    /// check.
    fn changed(&mut self) {
        if self.runs.is_empty() {
            self.span = None;
        }
        self.check();
    }

    /// The members ascend strictly, the runs are in the one representation
    /// (two runs whose members are consecutive differ in their bound), and
    /// they lie in the span, which is unset exactly when no member is left
    /// (checked in debug builds, in the library's unit tests and under the
    /// `checks` feature).
    #[inline(always)]
    fn check(&self) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            if let Some(i) =
                self.runs.windows(2).position(|w| w[0].betas.hi >= w[1].betas.lo || w[0].continued_by(&w[1]))
            {
                panic!(
                    "parked runs {:?} and {:?} at {i} and {} overlap or continue each other",
                    self.runs[i],
                    self.runs[i + 1],
                    i + 1
                );
            }
            match (self.runs.first(), self.runs.last(), self.span) {
                (None, None, None) => {}
                (Some(first), Some(last), Some((lo, hi))) if lo <= first.betas.lo && last.betas.hi <= hi => {}
                (first, last, span) => panic!("parked runs from {first:?} to {last:?} with the span {span:?}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::data_structures::runs::legacy_parked::points::{self, ParkedPoints};
    use std::collections::{BTreeMap, BTreeSet};

    /// The placed runs as their members, each with its run's answer.
    fn flat<P: Clone>(placed: Vec<(ParkedRun, P)>) -> Vec<(usize, P)> {
        placed.into_iter().flat_map(|(run, p)| (run.betas.lo..=run.betas.hi).map(move |tp| (tp, p.clone()))).collect()
    }

    /// The two ways the operators select parked betas on a time message.
    #[derive(Clone, Copy, Debug)]
    enum Selection {
        /// PREVIOUS and NEXT: the members in the range.
        Within,
        /// ONCE and EVENTUALLY with a window `[a, b]`, `a > 0`: nothing when
        /// the range lies outside the span, else the band of the witnesses.
        Band,
    }

    impl Selection {
        fn select(self, list: &Parked, lo: usize, hi: usize) -> Option<Members> {
            match self {
                Selection::Within => list.within(lo, hi),
                Selection::Band if list.band_rejects(lo, hi) => None,
                Selection::Band => list.band(Band::Witnesses, lo, hi),
            }
        }

        /// The release of `[lo, hi]` by `decide`, with the placed members.
        fn release<P: Clone>(
            self,
            list: &mut Parked,
            lo: usize,
            hi: usize,
            decide: impl FnMut(Run, &mut ()) -> (usize, Probe<P>),
        ) -> Vec<(usize, P)> {
            match self.select(list, lo, hi) {
                Some(m) => flat(list.release(m, decide)),
                None => Vec::new(),
            }
        }

        /// The same release on the frozen parked points.
        fn frozen<P>(
            self,
            list: &mut ParkedPoints,
            lo: usize,
            hi: usize,
            probe: impl FnMut(usize) -> Probe<P>,
        ) -> Vec<(usize, P)> {
            match self {
                Selection::Within => points::release_within(list, lo..hi, probe),
                Selection::Band => points::release_band(list, lo..hi, probe),
            }
        }
    }

    /// The span as the one-point bands in `0..=max` read it: the time points
    /// it does not skip. Exact for a span inside `0..=max`.
    fn span_read(rejects: impl Fn(usize, usize) -> bool, max: usize) -> Option<(usize, usize)> {
        let inside: Vec<usize> = (0..=max).filter(|x| !rejects(*x, *x)).collect();
        Some((*inside.first()?, *inside.last()?))
    }

    /// The list against the frozen parked points: the same members, each
    /// once, as the maximal runs of consecutive ones; the same first member,
    /// span and band edge, and the same skips on every band in `0..=max`.
    fn assert_same(live: &Parked, frozen: &ParkedPoints, max: usize, ctx: &str) {
        live.check();
        let members: Vec<usize> = live.members().map(|(tp, ())| tp).collect();
        assert_eq!(members, frozen.as_slice(), "members: {ctx}");
        let mut runs: Vec<Run> = Vec::new();
        for &tp in frozen.as_slice() {
            match runs.last_mut() {
                Some(last) if last.hi + 1 == tp => last.hi = tp,
                _ => runs.push(Run::point(tp)),
            }
        }
        assert_eq!(live.runs.iter().map(|r| r.betas).collect::<Vec<_>>(), runs, "representation: {ctx}");
        assert_eq!(live.is_empty(), frozen.is_empty(), "is_empty: {ctx}");
        assert_eq!(live.first().map(|(tp, ())| tp), frozen.first(), "first: {ctx}");
        assert_eq!(live.span, span_read(|lo, hi| frozen.band_rejects(lo, hi), max), "span: {ctx}");
        assert_eq!(live.band_edge(), frozen.band_edge(), "band_edge: {ctx}");
        for lo in 0..=max {
            for hi in 0..=max {
                assert_eq!(live.band_rejects(lo, hi), frozen.band_rejects(lo, hi), "band_rejects({lo}, {hi}): {ctx}");
            }
        }
    }

    // probe k answers by tp % 3: placed, waiting, dead, rotated by k
    fn probe(k: usize, tp: usize) -> Probe<usize> {
        match (tp + k) % 3 {
            0 => Probe::Placed(tp * 10),
            1 => Probe::Waiting,
            _ => Probe::Dead,
        }
    }

    /// The list against a set: every script of up to four operations on time
    /// points 0..=4, where an operation parks a point, releases one of six
    /// bands with one of three probes, or drops the dead with one of them,
    /// leaves the set the model leaves and releases what the model releases.
    #[test]
    fn parked_points_behave_as_a_set() {
        #[derive(Clone, Copy, Debug)]
        enum Op {
            Park(usize),
            Release(usize, usize, usize),
            DropDead(usize),
        }
        let mut ops = Vec::new();
        for tp in 0..=4 {
            ops.push(Op::Park(tp));
        }
        for (lo, hi) in [(0, 4), (1, 2), (2, 2), (3, 4), (0, 0), (4, 5)] {
            for k in 0..3 {
                ops.push(Op::Release(lo, hi, k));
            }
        }
        for k in 0..3 {
            ops.push(Op::DropDead(k));
        }
        let mut scripts: Vec<Vec<Op>> = vec![vec![]];
        let mut cases = 0usize;
        while let Some(script) = scripts.pop() {
            let mut list = Parked::new();
            let mut model: BTreeSet<usize> = BTreeSet::new();
            for op in &script {
                match *op {
                    Op::Park(tp) => {
                        list.park(Run::point(tp), ());
                        model.insert(tp);
                    }
                    Op::Release(lo, hi, k) => {
                        let got = Selection::Within.release(&mut list, lo, hi, one_by_one(|tp| probe(k, tp)));
                        let expected: Vec<(usize, usize)> = model
                            .range(lo..=hi)
                            .filter_map(|&tp| match probe(k, tp) {
                                Probe::Placed(p) => Some((tp, p)),
                                _ => None,
                            })
                            .collect();
                        model.retain(|&tp| !(lo..=hi).contains(&tp) || probe(k, tp) == Probe::Waiting);
                        assert_eq!(got, expected, "{script:?}");
                    }
                    Op::DropDead(k) => {
                        list.drop_dead(one_by_one(|tp| probe(k, tp)));
                        model.retain(|&tp| probe(k, tp) != Probe::Dead);
                    }
                }
                let members: Vec<usize> = list.members().map(|(tp, ())| tp).collect();
                assert_eq!(members, model.iter().copied().collect::<Vec<_>>(), "{script:?}");
                assert_eq!(list.is_empty(), model.is_empty());
                assert_eq!(list.first().map(|(tp, ())| tp), model.first().copied());
            }
            cases += 1;
            if script.len() < 4 {
                for op in &ops {
                    let mut grown = script.clone();
                    grown.push(*op);
                    scripts.push(grown);
                }
            }
        }
        assert_eq!(cases, 1 + 26 + 26 * 26 + 26 * 26 * 26 + 26 * 26 * 26 * 26);
    }

    /// Runs against the parked points frozen in `legacy_parked`: every script
    /// of up to four operations on time points 0..=5, where an operation
    /// parks a run of one to three points (repeats and overlaps included; the
    /// frozen list takes it point by point), releases one of six bands with
    /// one of three probes through either selection, or drops the dead with
    /// one of the probes. Every time point is parked at most once, as in the
    /// frozen list, the released points come in the same order and as often,
    /// and the span is the same.
    #[test]
    fn parked_runs_keep_a_repeated_point_once() {
        #[derive(Clone, Copy, Debug)]
        enum Op {
            Park(Run),
            Release(Selection, usize, usize, usize),
            DropDead(usize),
        }
        let mut ops = Vec::new();
        for lo in 0..=5 {
            for hi in lo..=(lo + 2).min(5) {
                ops.push(Op::Park(Run::new(lo, hi)));
            }
        }
        for selection in [Selection::Within, Selection::Band] {
            for (lo, hi) in [(0, 5), (1, 2), (2, 2), (3, 4), (0, 0), (5, 7)] {
                for k in 0..3 {
                    ops.push(Op::Release(selection, lo, hi, k));
                }
            }
        }
        for k in 0..3 {
            ops.push(Op::DropDead(k));
        }
        assert_eq!(ops.len(), 15 + 36 + 3);

        fn grow(script: &mut Vec<Op>, live: &Parked, frozen: &ParkedPoints, ops: &[Op], cases: &mut usize) {
            *cases += 1;
            if script.len() == 4 {
                return;
            }
            for op in ops {
                let (mut live, mut frozen) = (live.clone(), frozen.clone());
                let (got, expected) = match *op {
                    Op::Park(betas) => {
                        live.park(betas, ());
                        (betas.lo..=betas.hi).for_each(|tp| frozen.park(tp));
                        (vec![], vec![])
                    }
                    Op::Release(selection, lo, hi, k) => (
                        selection.release(&mut live, lo, hi, one_by_one(|tp| probe(k, tp))),
                        selection.frozen(&mut frozen, lo, hi, |tp| probe(k, tp)),
                    ),
                    Op::DropDead(k) => {
                        live.drop_dead(one_by_one(|tp| probe(k, tp)));
                        frozen.drop_dead(|tp| probe(k, tp));
                        (vec![], vec![])
                    }
                };
                script.push(*op);
                let ctx = format!("{script:?}");
                assert_eq!(got, expected, "released: {ctx}");
                let mut counts: BTreeMap<usize, usize> = BTreeMap::new();
                live.members().for_each(|(tp, ())| *counts.entry(tp).or_default() += 1);
                assert!(counts.values().all(|c| *c == 1), "a point parked twice: {ctx}");
                assert_eq!(counts.len(), frozen.len(), "members: {ctx}");
                assert_same(&live, &frozen, 7, &ctx);
                grow(script, &live, &frozen, ops, cases);
                script.pop();
            }
        }
        let mut cases = 0usize;
        grow(&mut Vec::new(), &Parked::new(), &ParkedPoints::new(), &ops, &mut cases);
        assert_eq!(cases, 1 + 54 + 54 * 54 + 54 * 54 * 54 + 54 * 54 * 54 * 54);
    }

    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    /// Answers by two masks over time points: placed (with ten times the time
    /// point) where `placed` has a bit, else dead where `dead` has one, else
    /// waiting.
    fn masked(placed: usize, dead: usize, tp: usize) -> Probe<usize> {
        if placed >> tp & 1 == 1 {
            Probe::Placed(tp * 10)
        } else if dead >> tp & 1 == 1 {
            Probe::Dead
        } else {
            Probe::Waiting
        }
    }

    /// Random scripts of parks (single points and runs, repeats included),
    /// releases through both selections with random answers, and clean-ups:
    /// after every step the members, their runs, the span and the band
    /// queries equal the frozen parked points, and every step releases what
    /// the frozen points release.
    #[test]
    fn every_operation_equals_the_per_entry_list() {
        for seed in 0..20_000u64 {
            let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let mut live = Parked::new();
            let mut frozen = ParkedPoints::new();
            let mut script = Vec::new();
            for step in 0..30 {
                match rng.below(7) {
                    0..=2 => {
                        let lo = rng.below(10);
                        let hi = lo + rng.below(3);
                        script.push(format!("park {lo}..={hi}"));
                        live.park(Run::new(lo, hi), ());
                        (lo..=hi).for_each(|tp| frozen.park(tp));
                    }
                    3..=5 => {
                        let selection = if rng.below(2) == 0 { Selection::Within } else { Selection::Band };
                        let lo = rng.below(12);
                        let hi = if rng.below(2) == 0 { rng.below(12) } else { lo + rng.below(5) };
                        let (placed, dead) = (rng.below(1 << 12), rng.below(1 << 12));
                        script.push(format!("{selection:?} {lo} {hi} placed {placed:b} dead {dead:b}"));
                        let got = selection.release(&mut live, lo, hi, one_by_one(|tp| masked(placed, dead, tp)));
                        let want = selection.frozen(&mut frozen, lo, hi, |tp| masked(placed, dead, tp));
                        assert_eq!(got, want, "seed {seed}, step {step}, script {script:?}");
                    }
                    _ => {
                        let dead = rng.below(1 << 12);
                        script.push(format!("drop dead {dead:b}"));
                        live.drop_dead(one_by_one(|tp| masked(0, dead, tp)));
                        frozen.drop_dead(|tp| masked(0, dead, tp));
                    }
                }
                assert_same(&live, &frozen, 13, &format!("seed {seed}, step {step}, script {script:?}"));
            }
        }
    }

    /// Every pair of parks of runs on 0..=5, then one release through each
    /// selection for every band on 0..=7 and every answer below, against the
    /// frozen parked points.
    #[test]
    fn two_parks_and_one_unpark_exhaustively() {
        let runs: Vec<Run> = (0..=5).flat_map(|lo| (lo..=5).map(move |hi| Run::new(lo, hi))).collect();
        for a in &runs {
            for b in &runs {
                let mut live = Parked::new();
                let mut frozen = ParkedPoints::new();
                for r in [a, b] {
                    live.park(*r, ());
                    (r.lo..=r.hi).for_each(|tp| frozen.park(tp));
                }
                assert_same(&live, &frozen, 7, &format!("{a:?} {b:?}"));
                for lo in 0..=7 {
                    for hi in 0..=7 {
                        for mask in [0usize, 0b111111, 0b010101, 0b101010, 0b000111, 0b111000] {
                            // the members off the mask wait, or are dead
                            for dead in [0, !mask] {
                                for selection in [Selection::Within, Selection::Band] {
                                    let ctx =
                                        format!("{a:?} {b:?} {selection:?} [{lo}, {hi}] mask {mask:b} dead {dead:b}");
                                    let (mut l, mut f) = (live.clone(), frozen.clone());
                                    let got =
                                        selection.release(&mut l, lo, hi, one_by_one(|tp| masked(mask, dead, tp)));
                                    let want = selection.frozen(&mut f, lo, hi, |tp| masked(mask, dead, tp));
                                    assert_eq!(got, want, "{ctx}");
                                    assert_same(&l, &f, 7, &ctx);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// A decide that answers for pieces of members alike, cut at random
    /// lengths, releases and cleans up as the frozen parked points do with a
    /// probe per point: the same members are placed, each with its answer,
    /// and the same members stay, in the same runs, with the same span. It
    /// also leaves the list a decide that answers member by member leaves.
    #[test]
    fn stretches_of_members_unpark_as_members_one_by_one() {
        for seed in 0..3000u64 {
            let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let mut parked = Parked::new();
            let mut points = ParkedPoints::new();
            for _ in 0..1 + rng.below(4) {
                let lo = rng.below(14);
                let betas = Run::new(lo, lo + rng.below(5));
                parked.park(betas, ());
                (betas.lo..=betas.hi).for_each(|tp| points.park(tp));
            }
            assert_same(&parked, &points, 19, &format!("seed {seed}, parked {parked:?}"));
            // answers in pieces: 0 waits, 1 dead, 2 placed with its piece's number
            let fates: Vec<(usize, usize)> = {
                let mut out = Vec::new();
                let mut piece = 0;
                while out.len() < 20 {
                    let fate = rng.below(3);
                    for _ in 0..1 + rng.below(4) {
                        out.push((fate, piece));
                    }
                    piece += 1;
                }
                out
            };
            let answer = |tp: usize| match fates[tp] {
                (0, _) => Probe::Waiting,
                (1, _) => Probe::Dead,
                (_, piece) => Probe::Placed(piece),
            };
            let cut = rng.below(4);
            let by_piece = |rest: Run, _: &mut ()| {
                let mut end = rest.lo;
                while end < rest.hi && fates[end + 1] == fates[rest.lo] && end - rest.lo < cut {
                    end += 1;
                }
                (end, answer(rest.lo))
            };
            let (lo, hi) = (rng.below(18), rng.below(18));
            for selection in [Selection::Within, Selection::Band] {
                let ctx = format!("seed {seed}, {selection:?} [{lo}, {hi}], cut {cut}, {parked:?}");
                let mut frozen = points.clone();
                let want = selection.frozen(&mut frozen, lo, hi, answer);
                let mut by_pieces = parked.clone();
                let got = selection.release(&mut by_pieces, lo, hi, by_piece);
                assert_eq!(got, want, "placed: {ctx}");
                assert_same(&by_pieces, &frozen, 19, &ctx);
                let mut by_member = parked.clone();
                let one_each = selection.release(&mut by_member, lo, hi, one_by_one(answer));
                assert_eq!(got, one_each, "placed, member by member: {ctx}");
                assert_eq!(by_pieces, by_member, "parked, member by member: {ctx}");
            }
            let ctx = format!("seed {seed}, drop dead, cut {cut}, {parked:?}");
            let mut frozen = points.clone();
            frozen.drop_dead(answer);
            let mut by_pieces = parked.clone();
            by_pieces.drop_dead(by_piece);
            assert_same(&by_pieces, &frozen, 19, &ctx);
            let mut by_member = parked.clone();
            by_member.drop_dead(one_by_one(answer));
            assert_eq!(by_pieces, by_member, "parked, member by member: {ctx}");
        }
    }

    /// Runs that reach `usize::MAX` park, join and leave without overflow.
    #[test]
    fn runs_at_the_top_of_the_domain() {
        let max = usize::MAX;
        let runs = |parked: &Parked| parked.runs.iter().map(|r| r.betas).collect::<Vec<_>>();
        let mut parked = Parked::new();
        parked.park(Run::new(max - 3, max), ());
        parked.park(Run::point(max), ());
        assert_eq!(runs(&parked), [Run::new(max - 3, max)]);
        // a member inside the band: that member
        let placed = Selection::Band.release(&mut parked, max, max, one_by_one(|_| Probe::Placed(())));
        assert_eq!(placed, [(max, ())]);
        assert_eq!(runs(&parked), [Run::new(max - 3, max - 1)]);
        // none inside: the nearest below
        let placed = Selection::Band.release(&mut parked, max, max, one_by_one(|_| Probe::Placed(())));
        assert_eq!(placed, [(max - 1, ())]);
        parked.park(Run::new(max - 1, max), ());
        assert_eq!(runs(&parked), [Run::new(max - 3, max)]);
        let placed = Selection::Within.release(
            &mut parked,
            max - 1,
            max,
            one_by_one(|tp| if tp == max { Probe::Dead } else { Probe::<()>::Waiting }),
        );
        assert!(placed.is_empty());
        assert_eq!(runs(&parked), [Run::new(max - 3, max - 1)]);
        assert_eq!(parked.span, Some((max - 3, max)));
        parked.drop_dead(|rest, _| (rest.hi, Probe::<()>::Dead));
        assert!(parked.is_empty());
        assert_eq!(parked.span, None);
    }
}
