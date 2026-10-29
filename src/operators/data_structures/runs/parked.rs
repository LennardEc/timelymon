//! Betas that wait for a timestamp or an alpha.
//!
//! A beta whose window cannot be placed when it arrives is parked under its
//! time point until the timestamps that place it are known: PREVIOUS waits
//! for the timestamps of the beta's time point and of the one after it, NEXT
//! for those of the beta's time point and of the one before it, the bounded
//! ONCE and EVENTUALLY windows that start above 0 for a time point whose
//! timestamp lies certainly inside the window. SINCE and UNTIL with a window
//! that starts above 0, and their negations, park a beta until the alphas
//! beside it and the timestamps place its window. A parked beta is only ever
//! probed against what is known at that moment, and [`Probe`] is the
//! answer: placed, still waiting, or dead.
//!
//! The formal model keeps a parked record while its time point is alive
//! (`alive_park`, OOOMon/Temporal.thy:176, 539-543); a dead point is one no
//! timestamp can make alive again, so dropping it keeps every verdict.
//!
//! A key keeps its parked betas as runs of consecutive time points
//! ([`Parked`]), each run one entry however many betas it holds.

use std::fmt::Debug;
use std::ops::Range;

use crate::core::gallop::prefix_end;
#[cfg(any(test, debug_assertions, feature = "checks"))]
use crate::core::run::RunSet;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
#[cfg(test)]
use crate::operators::data_structures::runs::legacy_parked::points::{self, ParkedPoints};
use crate::operators::data_structures::runs::record::{band_span, Band, BandGroup, Entry, Group, Members, Reading};
use crate::types::TransmissionRange;

/// What the facts known now make of a parked member: the timestamps, and for
/// SINCE, UNTIL and their negations also the alphas and the settled cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe<P> {
    /// The window can be placed now; `P` is what placing it needs.
    Placed(P),
    /// It stays parked: what is still to come can place it, or the walk
    /// leaves it for a later one.
    Waiting,
    /// It leaves the list unplaced: nothing still to come can place it, or
    /// the family's clean-up rule drops it. For PREVIOUS, NEXT and the
    /// bounded ONCE and EVENTUALLY windows, the timestamps it reads are known,
    /// or bounded by known neighbours, and leave no time point inside its
    /// window.
    Dead,
}

impl<P> Probe<P> {
    /// The answer without what placing the member needs.
    pub fn kind(&self) -> Probe<()> {
        match self {
            Probe::Placed(_) => Probe::Placed(()),
            Probe::Waiting => Probe::Waiting,
            Probe::Dead => Probe::Dead,
        }
    }
}

/// How a parked list keeps a beta that arrives at a time point it holds
/// already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Copies {
    /// The time point stays parked once: a probe answers both arrivals the
    /// same.
    Once,
    /// Each arrival is a member of its own, a copy with its own bound, parked
    /// before every copy of its time point that is parked already.
    EachArrival,
}

/// What the members of a parked run share besides their time points.
pub trait ParkedBound: Copy + Eq + Debug {
    /// How the list keeps a beta that arrives again.
    const COPIES: Copies;

    /// What the members read as the end of their alpha stretch; `None` when
    /// the list keeps no alpha stretch.
    fn seq(self) -> Option<Reading>;

    /// The bound of the member `tp` in its one written form.
    fn normal(self, tp: usize) -> Self;
}

/// PREVIOUS, NEXT and the bounded ONCE and EVENTUALLY windows: the members
/// share nothing, and a time point is parked once.
impl ParkedBound for () {
    const COPIES: Copies = Copies::Once;

    fn seq(self) -> Option<Reading> {
        None
    }

    fn normal(self, _tp: usize) {}
}

/// The bound of a parked SINCE or UNTIL beta (and of their negations): the
/// end of the alpha stretch beside it (SINCE: how far the alphas after it
/// reach; UNTIL: where those before it start), the beta's own time point or
/// one time point that the run shares.
pub type StretchBound = Reading;

/// Readers take the first copy's bound and convert copies in list order, so
/// every arrival is kept as a copy. A run whose members share the time point
/// `s` does not hold the member `s`, which reads its own time point and is
/// written as such.
impl ParkedBound for StretchBound {
    const COPIES: Copies = Copies::EachArrival;

    fn seq(self) -> Option<Reading> {
        Some(self)
    }

    fn normal(self, tp: usize) -> Self {
        match self {
            Reading::At(s) if s == tp => Reading::Own,
            bound => bound,
        }
    }
}

/// A decide for [`Parked::release`] and [`Parked::drop_dead`] that answers
/// for one member at a time, by `probe`, which may rewrite the member's
/// bound: each placed run that a release returns then holds one member.
pub fn one_by_one<B, P>(mut probe: impl FnMut(usize, &mut B) -> Probe<P>) -> impl FnMut(Run, &mut B) -> (usize, Probe<P>) {
    move |rest, bound| (rest.lo, probe(rest.lo, bound))
}

/// The answer of a decide for the members of a run from `first` on, found
/// by a galloping search ([`prefix_end`]): the last of the members up to
/// `end` that `probe` answers as it answers the member at `first`, with the
/// bound it leaves them in one written form, and that answer, without what
/// placing the members needs. `probe(tp, &mut bound)` answers for the member
/// `tp` of the run whose bound is `bound`, and may rewrite that bound; the
/// members answered for take the bound it left the member at `first`. For a
/// `probe` whose answers, bounds included, are alike on a prefix of
/// `first..=end`.
pub fn alike_answers<B: ParkedBound, P>(
    first: usize,
    end: usize,
    bound: &mut B,
    mut probe: impl FnMut(usize, &mut B) -> Probe<P>,
) -> (usize, Probe<()>) {
    let run_bound = *bound;
    let mut left = run_bound;
    let answer = probe(first, &mut left).kind();
    let left = left.normal(first);
    let last = prefix_end(first, end, |tp| {
        let mut b = run_bound;
        probe(tp, &mut b).kind() == answer && b.normal(tp) == left
    });
    *bound = left;
    (last, answer)
}

/// The last time point of `from..=to` before the first of `cuts` above
/// `from`: an answer that changes only at the cuts keeps its value up to
/// there.
pub fn before_cuts(from: usize, to: usize, cuts: &[usize]) -> usize {
    cuts.iter().filter(|cut| **cut > from).map(|cut| cut - 1).fold(to, usize::min)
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

    /// The member of the run whose bound has another written form, if any:
    /// the time point that the bound names as the end of the members' alpha
    /// stretch, when the run holds it, since that member reads its own time
    /// point ([`ParkedBound::normal`]).
    fn written_apart(&self) -> Option<usize> {
        match self.bound.seq() {
            Some(Reading::At(s)) if self.betas.contains(s) && self.bound.normal(s) != self.bound => Some(s),
            _ => None,
        }
    }

    /// The run in written form: the member written apart (if any) cut out as
    /// a run of its own, with its bound in its one form.
    fn written(self) -> impl Iterator<Item = ParkedRun<B>> {
        let Run { lo, hi } = self.betas;
        let pieces = match self.written_apart() {
            Some(s) => [
                (lo < s).then(|| self.over(lo, s - 1)),
                Some(ParkedRun { betas: Run::point(s), bound: self.bound.normal(s) }),
                (s < hi).then(|| self.over(s + 1, hi)),
            ],
            None => [Some(self), None, None],
        };
        pieces.into_iter().flatten()
    }
}

/// For the bands a parked run is a group of members: each member is its own
/// key and both its witnesses, and reads the end of its alpha stretch from
/// the run's bound.
impl<B: ParkedBound> BandGroup for ParkedRun<B> {
    #[inline]
    fn group(&self) -> Group {
        Group { items: self.betas, key: Reading::Own, witnesses: (Reading::Own, Reading::Own), seq: self.bound.seq() }
    }
}

/// The parked betas of one key, ascending by time point, as runs: each time
/// point once ([`Copies::Once`]: a beta that arrives twice at the same time
/// point, as an operator upstream can emit a position twice, is parked once,
/// since a probe answers both the same), or once per arrival
/// ([`Copies::EachArrival`]: the copies of a time point stand in the order
/// the list put them, the latest arrival first).
///
/// The runs are the maximal runs of members that follow each other in the
/// list, have consecutive time points and one written bound, so each list
/// has exactly one representation.
///
/// PREVIOUS and NEXT release the members inside a band of time points
/// ([`Parked::within`]). ONCE and EVENTUALLY release by the band rule of
/// their run lists ([`Parked::band`] with [`Band::Witnesses`]), behind the
/// span: the band skips the list when it lies outside the span of the members
/// parked since the list was last empty ([`Parked::band_rejects`]), a span
/// that a leaving member does not narrow; inside that span, a band that meets
/// no member selects the last member below it or the first above it. SINCE
/// and UNTIL release by their own band rules and never read the span.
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

    /// The number of members, copies counted.
    pub fn len(&self) -> usize {
        self.runs.iter().map(|r| r.betas.hi - r.betas.lo + 1).sum()
    }

    /// The first member, with its bound.
    pub fn first(&self) -> Option<(usize, B)> {
        self.runs.first().map(|r| (r.betas.lo, r.bound))
    }

    /// The least of `min(tp, seq)` over the members, `seq` the end of a
    /// member's alpha stretch where the list keeps one: per run, its first
    /// member's.
    pub fn min_anchor(&self) -> Option<usize> {
        self.runs
            .iter()
            .map(|r| {
                let tp = r.betas.lo;
                r.bound.seq().map_or(tp, |seq| tp.min(seq.at(tp)))
            })
            .min()
    }

    /// The runs, in list order.
    pub fn runs(&self) -> &[ParkedRun<B>] {
        &self.runs
    }

    /// Every member with its bound, in list order.
    pub fn members(&self) -> impl Iterator<Item = (usize, B)> + '_ {
        self.runs.iter().flat_map(|r| (r.betas.lo..=r.betas.hi).map(move |tp| (tp, r.bound)))
    }

    /// Parks the members of `betas` with `bound`. A member whose time point
    /// is parked already stays parked once, with its bound
    /// ([`Copies::Once`]), or is parked again as a copy before every copy of
    /// its time point ([`Copies::EachArrival`]).
    pub fn park(&mut self, betas: Run, bound: B) {
        self.widen(betas);
        // runs[i..j] hold the members parked already at the time points of
        // `betas`
        let i = self.runs.partition_point(|r| r.betas.hi < betas.lo);
        let j = self.runs.partition_point(|r| r.betas.lo <= betas.hi);
        let new = ParkedRun { betas, bound };
        let pieces = match B::COPIES {
            Copies::Once => Self::joined_once(&self.runs[i..j], new),
            Copies::EachArrival => Self::joined_as_copies(&self.runs[i..j], new),
        };
        self.replace(i, j, pieces);
        self.changed();
    }

    /// The runs `parked` with the members of `new` that they do not hold, in
    /// list order.
    fn joined_once(parked: &[ParkedRun<B>], new: ParkedRun<B>) -> Vec<ParkedRun<B>> {
        let mut pieces = Vec::with_capacity(2 * parked.len() + 1);
        // the first member of `new` above the runs passed so far; `None` past
        // `usize::MAX`
        let mut next = Some(new.betas.lo);
        for r in parked {
            if let Some(n) = next.filter(|n| *n < r.betas.lo) {
                pieces.push(new.over(n, r.betas.lo - 1));
            }
            pieces.push(*r);
            next = r.betas.hi.checked_add(1);
        }
        if let Some(n) = next.filter(|n| *n <= new.betas.hi) {
            pieces.push(new.over(n, new.betas.hi));
        }
        pieces
    }

    /// The runs `parked` with every member of `new` as a copy, in list order:
    /// a new member goes after every member below its time point and before
    /// every copy of its time point.
    fn joined_as_copies(parked: &[ParkedRun<B>], new: ParkedRun<B>) -> Vec<ParkedRun<B>> {
        let mut pieces = Vec::with_capacity(2 * parked.len() + 1);
        // the first member of `new` not placed yet; `None` past `usize::MAX`
        let mut next = Some(new.betas.lo);
        for r in parked {
            // the members of `r` at the time points of new members not placed
            // yet: `[p, q]`
            let Some(n) = next else {
                pieces.push(*r);
                continue;
            };
            let (p, q) = (r.betas.lo.max(n), r.betas.hi.min(new.betas.hi));
            if p > q {
                pieces.push(*r);
                continue;
            }
            if r.betas.lo < p {
                pieces.push(r.over(r.betas.lo, p - 1));
            }
            for tp in p..=q {
                // the new members up to `tp` go before the copy of `tp`
                pieces.push(new.over(if tp == p { n } else { tp }, tp));
                pieces.push(r.over(tp, tp));
            }
            next = q.checked_add(1);
            if q < r.betas.hi {
                pieces.push(r.over(q + 1, r.betas.hi));
            }
        }
        if let Some(n) = next.filter(|n| *n <= new.betas.hi) {
            pieces.push(new.over(n, new.betas.hi));
        }
        pieces
    }

    /// Widens the span by `betas`.
    fn widen(&mut self, betas: Run) {
        self.span = Some(self.span.map_or((betas.lo, betas.hi), |(lo, hi)| (lo.min(betas.lo), hi.max(betas.hi))));
    }

    /// The list of `members`, given in list order (ascending by time point).
    #[cfg(test)]
    pub fn from_members(members: impl IntoIterator<Item = (usize, B)>) -> Self {
        let mut list = Parked::new();
        for (tp, bound) in members {
            list.widen(Run::point(tp));
            let end = list.runs.len();
            list.replace(end, end, vec![ParkedRun { betas: Run::point(tp), bound }]);
        }
        list.changed();
        list
    }

    /// The lowest and the highest member parked since the list was last
    /// empty.
    #[cfg(test)]
    pub fn span(&self) -> Option<(usize, usize)> {
        self.span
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
    /// runs around them, in written form, and joins the runs that then
    /// continue each other, those around the replaced ones included.
    fn replace(&mut self, i: usize, j: usize, pieces: Vec<ParkedRun<B>>) {
        let from = i.saturating_sub(1);
        let to = (j + 1).min(self.runs.len());
        let mut joined: Vec<ParkedRun<B>> = Vec::with_capacity(to - from + pieces.len());
        let pieces = pieces.into_iter().flat_map(ParkedRun::written);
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

    /// The members ascend (strictly, unless the list keeps copies), the runs
    /// are in the one representation (in written form, and two runs whose
    /// members are consecutive differ in their bound), and they lie in the
    /// span, which is unset exactly when no member is left (checked in debug
    /// builds, in the library's unit tests and under the `checks` feature).
    #[inline(always)]
    fn check(&self) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            let ascend = |w: &[ParkedRun<B>]| match B::COPIES {
                Copies::Once => w[0].betas.hi < w[1].betas.lo,
                Copies::EachArrival => w[0].betas.hi <= w[1].betas.lo,
            };
            if let Some(i) = self.runs.windows(2).position(|w| !ascend(w) || w[0].continued_by(&w[1])) {
                panic!(
                    "parked runs {:?} and {:?} at {i} and {} overlap or continue each other",
                    self.runs[i],
                    self.runs[i + 1],
                    i + 1
                );
            }
            if let Some(r) = self.runs.iter().find(|r| r.written_apart().is_some()) {
                panic!("parked run {r:?} holds the member its bound names");
            }
            match (self.runs.first(), self.runs.last(), self.span) {
                (None, None, None) => {}
                (Some(first), Some(last), Some((lo, hi))) if lo <= first.betas.lo && last.betas.hi <= hi => {}
                (first, last, span) => panic!("parked runs from {first:?} to {last:?} with the span {span:?}"),
            }
        }
    }
}

impl Parked<()> {
    /// Releases the members `m` by `decide`, as [`Parked::release`] does, and
    /// returns the placed ones as the ranges they form, ascending, one range
    /// per answer: the time path of PREVIOUS, NEXT and of ONCE and EVENTUALLY
    /// with a window that starts above 0 releases its parked betas an alike
    /// run at a time and hands these ranges to the range insert.
    pub fn release_ranges(&mut self, m: Members, decide: impl FnMut(Run, &mut ()) -> (usize, Probe<()>)) -> Vec<TransmissionRange> {
        self.release(m, decide).into_iter().map(|(placed, ())| placed.betas.into()).collect()
    }
}

/// The positions of the runs a key of bounded ONCE or EVENTUALLY took off its
/// run list because their windows had settled, kept in test, debug and checks
/// builds (other builds keep nothing). A run is the memory of the positions
/// it emitted: a beta placed onto one of them later finds no run there and
/// emits it a second time. No parked beta can be: every time point whose
/// timestamp can place it lies in the run's window, and under the timestamp
/// contract each one's timestamp arrived, and its time message swept the
/// parked betas it can place, before the window settled
/// ([`SettledRuns::check_released`]).
#[derive(Clone, Debug, Default)]
pub struct SettledRuns {
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    positions: RunSet,
}

impl SettledRuns {
    /// The run holding the positions `lowest..=highest` left the run list
    /// with its window settled.
    pub fn settle(&mut self, lowest: usize, highest: usize) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.positions.insert(Run::new(lowest, highest));
        #[cfg(not(any(test, debug_assertions, feature = "checks")))]
        let _ = (lowest, highest);
    }

    /// The parked betas a release placed, `placed`, hold no position of a run
    /// whose window has settled. `probe` answers a member as the release did,
    /// with the positions of its record. Read alike or by number, the records
    /// of a timestamp span's members rise with them, so they lie between the
    /// first one's first position and the last one's last.
    pub fn check_released(
        &self,
        placed: &[TransmissionRange],
        obs_seq: &mut ObservationSequence,
        mut probe: impl FnMut(usize, &mut ObservationSequence) -> Probe<Range<usize>>,
    ) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        for range in placed {
            let spans: Vec<Run> = obs_seq.timestamp_spans(range.start(), range.end()).map(|span| span.tps).collect();
            for Run { lo, hi } in spans {
                let (Probe::Placed(first), Probe::Placed(last)) = (probe(lo, obs_seq), probe(hi, obs_seq)) else {
                    panic!("released parked betas {lo}..={hi} are not placed");
                };
                let (from, to) = (first.start.min(last.start), first.end.max(last.end));
                if let Some(run) = self.positions.successor(from).filter(|run| run.lo <= to) {
                    panic!(
                        "parked betas {lo}..={hi} placed at positions {from}..={to} after the run holding \
                         {}..={} had settled: the timestamp contract gives every time point its timestamp \
                         before it settles, and its time message sweeps the parked betas it can place",
                        run.lo, run.hi
                    );
                }
            }
        }
        #[cfg(not(any(test, debug_assertions, feature = "checks")))]
        let _ = (placed, obs_seq, &mut probe);
    }
}

/// The two ways the operators select parked betas on a time message.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub enum Selection {
    /// PREVIOUS and NEXT: the members in the range.
    Within,
    /// ONCE and EVENTUALLY with a window `[a, b]`, `a > 0`: nothing when the
    /// range lies outside the span, else the band of the witnesses.
    Band,
}

#[cfg(test)]
impl Selection {
    /// The members the selection picks for `[lo, hi]`.
    pub fn select(self, list: &Parked, lo: usize, hi: usize) -> Option<Members> {
        match self {
            Selection::Within => list.within(lo, hi),
            Selection::Band if list.band_rejects(lo, hi) => None,
            Selection::Band => list.band(Band::Witnesses, lo, hi),
        }
    }

    /// The same release on the parked points frozen at the merge.
    pub fn frozen<P>(self, list: &mut ParkedPoints, lo: usize, hi: usize, probe: impl FnMut(usize) -> Probe<P>) -> Vec<(usize, P)> {
        match self {
            Selection::Within => points::release_within(list, lo..hi, probe),
            Selection::Band => points::release_band(list, lo..hi, probe),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    /// The placed runs as their members, each with its run's answer.
    fn flat<P: Clone>(placed: Vec<(ParkedRun, P)>) -> Vec<(usize, P)> {
        placed.into_iter().flat_map(|(run, p)| (run.betas.lo..=run.betas.hi).map(move |tp| (tp, p.clone()))).collect()
    }

    impl Selection {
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
                        let got = Selection::Within.release(&mut list, lo, hi, one_by_one(|tp, _| probe(k, tp)));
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
                        list.drop_dead(one_by_one(|tp, _| probe(k, tp)));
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
                        selection.release(&mut live, lo, hi, one_by_one(|tp, _| probe(k, tp))),
                        selection.frozen(&mut frozen, lo, hi, |tp| probe(k, tp)),
                    ),
                    Op::DropDead(k) => {
                        live.drop_dead(one_by_one(|tp, _| probe(k, tp)));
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
                        let got = selection.release(&mut live, lo, hi, one_by_one(|tp, _| masked(placed, dead, tp)));
                        let want = selection.frozen(&mut frozen, lo, hi, |tp| masked(placed, dead, tp));
                        assert_eq!(got, want, "seed {seed}, step {step}, script {script:?}");
                    }
                    _ => {
                        let dead = rng.below(1 << 12);
                        script.push(format!("drop dead {dead:b}"));
                        live.drop_dead(one_by_one(|tp, _| masked(0, dead, tp)));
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
                                        selection.release(&mut l, lo, hi, one_by_one(|tp, _| masked(mask, dead, tp)));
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
                let one_each = selection.release(&mut by_member, lo, hi, one_by_one(|tp, _| answer(tp)));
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
            by_member.drop_dead(one_by_one(|tp, _| answer(tp)));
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
        let placed = Selection::Band.release(&mut parked, max, max, one_by_one(|_, _| Probe::Placed(())));
        assert_eq!(placed, [(max, ())]);
        assert_eq!(runs(&parked), [Run::new(max - 3, max - 1)]);
        // none inside: the nearest below
        let placed = Selection::Band.release(&mut parked, max, max, one_by_one(|_, _| Probe::Placed(())));
        assert_eq!(placed, [(max - 1, ())]);
        parked.park(Run::new(max - 1, max), ());
        assert_eq!(runs(&parked), [Run::new(max - 3, max)]);
        let placed = Selection::Within.release(
            &mut parked,
            max - 1,
            max,
            one_by_one(|tp, _| if tp == max { Probe::Dead } else { Probe::<()>::Waiting }),
        );
        assert!(placed.is_empty());
        assert_eq!(runs(&parked), [Run::new(max - 3, max - 1)]);
        assert_eq!(parked.span, Some((max - 3, max)));
        parked.drop_dead(|rest, _| (rest.hi, Probe::<()>::Dead));
        assert!(parked.is_empty());
        assert_eq!(parked.span, None);
    }

    /// The check that stands in for keeping the runs whose windows have
    /// settled fires: once the run holding 5..=7 has settled, a release that
    /// places the parked beta at 2 onto one of its positions panics, and one
    /// that places it beside the run does not. The probe answers the beta's
    /// record as the operators' probes do, its first and its last position as
    /// `first..last`, both included.
    #[test]
    fn a_release_onto_a_settled_run_panics() {
        use crate::operators::data_structures::observation_sequence::TimeSeq;
        use std::panic::{catch_unwind, AssertUnwindSafe};

        let mut obs = ObservationSequence::init();
        for tp in 0..10 {
            obs.insert(tp, tp);
        }
        let mut settled = SettledRuns::default();
        settled.settle(5, 7);
        let mut release = |positions: Range<usize>| {
            let check = || settled.check_released(&[TransmissionRange::Single(2)], &mut obs, |_, _| Probe::Placed(positions.clone()));
            catch_unwind(AssertUnwindSafe(check)).err().map(|e| *e.downcast::<String>().unwrap())
        };
        for positions in [4..4, 8..8, 3..4, 8..9] {
            assert_eq!(release(positions.clone()), None, "placed at {positions:?}");
        }
        for positions in [4..5, 6..6, 7..8, 5..7, 0..9] {
            let message = release(positions.clone()).unwrap_or_else(|| panic!("placed at {positions:?}: no panic"));
            assert!(message.contains("after the run holding 5..=7 had settled"), "{message}");
        }
    }

    mod copies {
        //! [`Parked<StretchBound>`] against the per-point lists of `(tp, seq)`
        //! entries it replaced: a new entry goes in before every entry of its
        //! time point (`insertion_point`, as the frozen `insert_into_park`
        //! put it), so the copies of one time point stand in their order, and
        //! every walk reads and rewrites the entries in list order.

        use super::{Lcg, Members, Parked, ParkedRun, Probe, Run, StretchBound};
        use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSeqA, PastSeqA};
        use crate::operators::data_structures::runs::legacy_parked::seqs;
        use crate::operators::data_structures::runs::record::{band_span, insertion_point, Band, Reading};
        use crate::types::Intervals;

        const ARMS: [Band; 7] = [
            Band::Key,
            Band::Witnesses,
            Band::SinceReach,
            Band::SinceReachByFirst,
            Band::UntilReach,
            Band::SinceOpen,
            Band::UntilOpen,
        ];

        /// The entries of a list, in list order.
        fn entries(parked: &Parked<StretchBound>) -> Vec<(usize, usize)> {
            parked.members().map(|(tp, bound)| (tp, bound.at(tp))).collect()
        }

        /// The entries of placed runs, in the order a release returned them.
        fn placed_entries<P>(placed: &[(ParkedRun<StretchBound>, P)]) -> Vec<(usize, usize)> {
            placed.iter().flat_map(|(run, _)| (run.betas.lo..=run.betas.hi).map(move |tp| (tp, run.bound.at(tp)))).collect()
        }

        /// The list index of each member of `m`, as a range.
        fn indices(parked: &Parked<StretchBound>, m: Members) -> std::ops::Range<usize> {
            let index = |run: usize, tp: usize| {
                let before: usize = parked.runs[..run].iter().map(|r| r.betas.hi - r.betas.lo + 1).sum();
                before + tp - parked.runs[run].betas.lo
            };
            index(m.first.run, m.first.tp)..index(m.last.run, m.last.tp) + 1
        }

        /// The list against its entries: the same entries, first entry,
        /// least anchor, length, the maximal runs of one written bound as its
        /// representation, and on every band of every arm and every `[lo,
        /// hi]` in `0..=max` the members the same rule selects over the
        /// entries written out as records, and the same members in a band.
        fn assert_same(parked: &Parked<StretchBound>, list: &[(usize, usize)], max: usize, ctx: &str) {
            parked.check();
            assert_eq!(entries(parked), list, "entries: {ctx}");
            assert_eq!(parked.first().map(|(tp, bound)| (tp, bound.at(tp))), list.first().copied(), "first: {ctx}");
            assert_eq!(parked.min_anchor(), list.iter().map(|(tp, seq)| *tp.min(seq)).min(), "min_anchor: {ctx}");
            assert_eq!((parked.len(), parked.is_empty()), (list.len(), list.is_empty()), "len: {ctx}");
            let written = Parked::from_members(list.iter().map(|&(tp, seq)| (tp, Reading::At(seq))));
            assert_eq!(parked.runs, written.runs, "representation: {ctx}");
            let records: Vec<PastSeqA> = list.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();
            for lo in 0..=max {
                for hi in 0..=max {
                    for band in ARMS {
                        let got = parked.band(band, lo, hi).map(|m| indices(parked, m));
                        assert_eq!(got, band_span(&records, band, lo, hi).map(|m| m.runs()), "{band:?} [{lo}, {hi}]: {ctx}");
                    }
                    let inside: Vec<usize> = (0..list.len()).filter(|i| (lo..=hi).contains(&list[*i].0)).collect();
                    let want = inside.first().map(|first| *first..inside.last().unwrap() + 1);
                    assert_eq!(parked.within(lo, hi).map(|m| indices(parked, m)), want, "within [{lo}, {hi}]: {ctx}");
                }
            }
        }

        /// A per-point list: `insert_into_park` as the frozen SINCE or UNTIL
        /// subscriber ran it, or `insertion_point` over the entries as records.
        #[derive(Clone, Copy, Debug)]
        enum Oracle {
            Since,
            Until,
            Records,
        }

        impl Oracle {
            fn insert(self, list: &mut Vec<(usize, usize)>, tp: usize, seq: usize) {
                match self {
                    Oracle::Since => {
                        let parked = list.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();
                        let mut sats = seqs::PastSatsA { satisfactions: vec![], parked, min_tp: None, max_tp: None };
                        seqs::since::insert_into_park(&mut sats, PastSeqA { tp, seq });
                        *list = sats.parked.iter().map(|p| (p.tp, p.seq)).collect();
                    }
                    Oracle::Until => {
                        let parked = list.iter().map(|&(tp, seq)| FutureSeqA { tp, seq }).collect();
                        let mut sats = seqs::FutureSatsA { satisfactions: vec![], parked, min_tp: None, max_tp: None };
                        seqs::until::insert_into_park(&mut sats, FutureSeqA { tp, seq });
                        *list = sats.parked.iter().map(|p| (p.tp, p.seq)).collect();
                    }
                    Oracle::Records => {
                        let records: Vec<PastSeqA> = list.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();
                        list.insert(insertion_point(&records, tp), (tp, seq));
                    }
                }
            }
        }

        /// What a walk makes of an entry: it stays, stays with a new bound,
        /// or leaves (placed or dead), as a function of the entry.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Fate {
            Keep,
            Rebound(usize),
            Placed,
            Dead,
        }

        /// A fate per entry from three masks over `tp + seq` (keep, rebind to
        /// `target`, place; dead otherwise).
        fn fate(masks: [usize; 3], target: usize, tp: usize, seq: usize) -> Fate {
            let bit = |mask: usize| mask >> ((tp + seq) % 14) & 1 == 1;
            if bit(masks[0]) {
                Fate::Keep
            } else if bit(masks[1]) {
                Fate::Rebound(target)
            } else if bit(masks[2]) {
                Fate::Placed
            } else {
                Fate::Dead
            }
        }

        /// The walk over the entries `span` of the list: the placed entries
        /// in order; the dead leave; the others stay, rebound or not.
        fn walk(list: &mut Vec<(usize, usize)>, span: std::ops::Range<usize>, fate: impl Fn(usize, usize) -> Fate) -> Vec<(usize, usize)> {
            let mut placed = Vec::new();
            let mut kept = Vec::new();
            for (i, &(tp, seq)) in list.iter().enumerate() {
                if !span.contains(&i) {
                    kept.push((tp, seq));
                    continue;
                }
                match fate(tp, seq) {
                    Fate::Keep => kept.push((tp, seq)),
                    Fate::Rebound(to) => kept.push((tp, to)),
                    Fate::Placed => placed.push((tp, seq)),
                    Fate::Dead => {}
                }
            }
            *list = kept;
            placed
        }

        /// The same answer as a decide: for the first members of `rest`
        /// whose fate is the first one's, at most `cut + 1` of them.
        fn decide(fate: impl Fn(usize, usize) -> Fate, cut: usize) -> impl FnMut(Run, &mut StretchBound) -> (usize, Probe<()>) {
            move |rest, bound| {
                let answer = fate(rest.lo, bound.at(rest.lo));
                let mut last = rest.lo;
                while last < rest.hi && last - rest.lo < cut && fate(last + 1, bound.at(last + 1)) == answer {
                    last += 1;
                }
                let probe = match answer {
                    Fate::Keep => Probe::Waiting,
                    Fate::Rebound(to) => {
                        *bound = Reading::At(to);
                        Probe::Waiting
                    }
                    Fate::Placed => Probe::Placed(()),
                    Fate::Dead => Probe::Dead,
                };
                (last, probe)
            }
        }

        /// A seq for a member: its own time point, one off it, or one that a
        /// run of members shares.
        fn seq(rng: &mut Lcg, tp: usize, shared: usize) -> usize {
            match rng.below(4) {
                0 => tp,
                1 => tp + 1,
                2 => tp.saturating_sub(1),
                _ => shared,
            }
        }

        /// Random scripts of parks (single betas, repeats with other bounds,
        /// runs over parked betas), releases through every band of one
        /// member at a time, and clean-ups, against the frozen
        /// `insert_into_park` of SINCE and of UNTIL: after every step the
        /// entries stand in the order the frozen list put them, each copy
        /// with its bound, every band selects what it selects over the
        /// entries as records, and every step places what the walk over the
        /// frozen list places, in its order.
        #[test]
        fn parked_lists_keep_every_copy_where_the_list_put_it() {
            let mut states_with_copies = 0usize;
            for oracle in [Oracle::Since, Oracle::Until] {
                for seed in 0..10_000u64 {
                    let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
                    let mut parked = Parked::<StretchBound>::new();
                    let mut list: Vec<(usize, usize)> = Vec::new();
                    let mut script = Vec::new();
                    for step in 0..20 {
                        match rng.below(6) {
                            0 | 1 => {
                                let tp = rng.below(8);
                                let shared = rng.below(10);
                                let s = seq(&mut rng, tp, shared);
                                script.push(format!("park {tp} at {s}"));
                                parked.park(Run::point(tp), Reading::At(s));
                                oracle.insert(&mut list, tp, s);
                            }
                            2 => {
                                let lo = rng.below(8);
                                let hi = lo + rng.below(3);
                                let bound = if rng.below(2) == 0 { Reading::Own } else { Reading::At(rng.below(10)) };
                                script.push(format!("park {lo}..={hi} {bound:?}"));
                                parked.park(Run::new(lo, hi), bound);
                                (lo..=hi).for_each(|tp| oracle.insert(&mut list, tp, bound.at(tp)));
                            }
                            3 | 4 => {
                                let band = ARMS[rng.below(ARMS.len())];
                                let lo = rng.below(10);
                                let hi = lo + rng.below(4);
                                let masks = [rng.below(1 << 14), rng.below(1 << 14), rng.below(1 << 14)];
                                let target = rng.below(10);
                                script.push(format!("release {band:?} [{lo}, {hi}] {masks:?} to {target}"));
                                let records: Vec<PastSeqA> = list.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();
                                let iv = if lo == hi { Intervals::Literal(lo) } else { Intervals::Interval(lo, hi) };
                                let want = match seqs::select(&records, band, iv) {
                                    Some(span) => walk(&mut list, span, |tp, seq| fate(masks, target, tp, seq)),
                                    None => vec![],
                                };
                                let got = match parked.band(band, lo, hi) {
                                    Some(m) => placed_entries(&parked.release(m, decide(|tp, seq| fate(masks, target, tp, seq), 0))),
                                    None => vec![],
                                };
                                assert_eq!(got, want, "placed: {oracle:?} seed {seed} step {step} {script:?}");
                            }
                            _ => {
                                let masks = [rng.below(1 << 14), 0, 0];
                                script.push(format!("drop dead {:b}", masks[0]));
                                // a clean-up drops the dead and keeps the others as they are
                                let dead = |tp, seq| if fate(masks, 0, tp, seq) == Fate::Keep { Fate::Keep } else { Fate::Dead };
                                walk(&mut list, 0..usize::MAX, dead);
                                parked.drop_dead(decide(dead, 0));
                            }
                        }
                        let ctx = format!("{oracle:?} seed {seed} step {step} {script:?}");
                        states_with_copies += list.windows(2).any(|w| w[0].0 == w[1].0 && w[0].1 != w[1].1) as usize;
                        assert_same(&parked, &list, 12, &ctx);
                    }
                }
            }
            assert!(states_with_copies > 10_000, "{states_with_copies} states with copies of different bounds");
        }

        /// Random scripts of parks (single betas, repeats with other bounds,
        /// runs over parked betas) and walks over all members whose decide
        /// keeps, rebinds, places and drops pieces of members cut at random
        /// lengths, against the per-point list with `insertion_point`: after
        /// every step the entries, in order, equal the list's.
        #[test]
        fn every_operation_equals_the_per_point_list() {
            let mut steps_with_copies = 0;
            for seed in 0..20_000u64 {
                let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
                let mut parked = Parked::<StretchBound>::new();
                let mut list: Vec<(usize, usize)> = Vec::new();
                let mut script = Vec::new();
                for step in 0..25 {
                    match rng.below(5) {
                        0 | 1 => {
                            let tp = rng.below(12);
                            let shared = rng.below(14);
                            let s = seq(&mut rng, tp, shared);
                            script.push(format!("park {tp} at {s}"));
                            parked.park(Run::point(tp), Reading::At(s));
                            Oracle::Records.insert(&mut list, tp, s);
                        }
                        2 => {
                            let lo = rng.below(12);
                            let hi = lo + rng.below(4);
                            let bound = if rng.below(2) == 0 { Reading::Own } else { Reading::At(rng.below(16)) };
                            script.push(format!("park {lo}..={hi} {bound:?}"));
                            parked.park(Run::new(lo, hi), bound);
                            (lo..=hi).for_each(|tp| Oracle::Records.insert(&mut list, tp, bound.at(tp)));
                        }
                        _ => {
                            let masks = [rng.below(1 << 14), rng.below(1 << 14), rng.below(1 << 14)];
                            let target = rng.below(16);
                            let cut = rng.below(3);
                            let fate = |tp, seq| fate(masks, target, tp, seq);
                            if rng.below(3) == 0 {
                                script.push(format!("drop dead {masks:?} to {target} cut {cut}"));
                                // dead members leave, placed ones stay
                                let dropped = |tp, seq| match fate(tp, seq) {
                                    Fate::Placed => Fate::Keep,
                                    other => other,
                                };
                                walk(&mut list, 0..usize::MAX, dropped);
                                parked.drop_dead(decide(dropped, cut));
                            } else {
                                script.push(format!("release {masks:?} to {target} cut {cut}"));
                                let want = walk(&mut list, 0..usize::MAX, fate);
                                let got = match parked.within(0, usize::MAX) {
                                    Some(m) => placed_entries(&parked.release(m, decide(fate, cut))),
                                    None => vec![],
                                };
                                assert_eq!(got, want, "placed: seed {seed}, step {step}, script {script:?}");
                            }
                        }
                    }
                    steps_with_copies += list.windows(2).any(|w| w[0].0 == w[1].0 && w[0].1 != w[1].1) as usize;
                    let ctx = format!("seed {seed}, step {step}, script {script:?}");
                    assert_eq!(entries(&parked), list, "{ctx}");
                    assert_eq!(parked.runs, Parked::from_members(list.iter().map(|&(tp, seq)| (tp, Reading::At(seq)))).runs, "{ctx}");
                }
            }
            assert!(steps_with_copies > 1000, "{steps_with_copies} states with copies of different bounds");
        }

        /// On random lists with copies, the members every band and `within`
        /// select are the index ranges the same rule selects over the
        /// entries, and a release over them walks exactly those entries.
        #[test]
        fn positions_and_span_sweeps_equal_index_ranges_of_the_list() {
            let mut checked = 0;
            for seed in 0..20_000u64 {
                let mut rng = Lcg(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
                let mut parked = Parked::<StretchBound>::new();
                let mut list: Vec<(usize, usize)> = Vec::new();
                for _ in 0..rng.below(12) {
                    if rng.below(3) == 0 {
                        let lo = rng.below(12);
                        let hi = lo + rng.below(4);
                        let bound = if rng.below(2) == 0 { Reading::Own } else { Reading::At(rng.below(16)) };
                        parked.park(Run::new(lo, hi), bound);
                        (lo..=hi).for_each(|tp| Oracle::Records.insert(&mut list, tp, bound.at(tp)));
                    } else {
                        let tp = rng.below(12);
                        let shared = rng.below(14);
                        let s = seq(&mut rng, tp, shared);
                        parked.park(Run::point(tp), Reading::At(s));
                        Oracle::Records.insert(&mut list, tp, s);
                    }
                }
                let (lo, hi) = (rng.below(16), rng.below(16));
                let band = ARMS[rng.below(ARMS.len())];
                let records: Vec<PastSeqA> = list.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();
                let ctx = format!("seed {seed}, list {list:?}, {band:?} [{lo}, {hi}]");
                let selected = if rng.below(2) == 0 {
                    let m = parked.band(band, lo, hi);
                    assert_eq!(m.map(|m| indices(&parked, m)), band_span(&records, band, lo, hi).map(|m| m.runs()), "band: {ctx}");
                    m
                } else {
                    parked.within(lo, hi)
                };
                let Some(m) = selected else { continue };
                let span = indices(&parked, m);
                let masks = [rng.below(1 << 14), rng.below(1 << 14), rng.below(1 << 14)];
                let target = rng.below(16);
                let fate = |tp, seq| fate(masks, target, tp, seq);
                let want = walk(&mut list, span, fate);
                let got = placed_entries(&parked.release(m, decide(fate, rng.below(3))));
                assert_eq!(got, want, "placed: {ctx}");
                assert_same(&parked, &list, 15, &ctx);
                checked += 1;
            }
            assert!(checked > 5_000, "{checked} releases");
        }

        /// Runs with copies that reach `usize::MAX` park and leave without
        /// overflow.
        #[test]
        fn runs_with_copies_at_the_top_of_the_domain() {
            let max = usize::MAX;
            let mut parked = Parked::<StretchBound>::new();
            parked.park(Run::new(max - 3, max), Reading::Own);
            parked.park(Run::point(max), Reading::At(7));
            assert_eq!(entries(&parked), [(max - 3, max - 3), (max - 2, max - 2), (max - 1, max - 1), (max, 7), (max, max)]);
            assert_eq!((parked.len(), parked.min_anchor()), (5, Some(7)));
            let every = parked.within(0, max).unwrap();
            let placed = parked.release(every, |rest, _| (rest.hi, if rest.lo == max { Probe::Placed(()) } else { Probe::Waiting }));
            // both copies of the top member leave, each its own run
            assert_eq!(placed.iter().map(|(run, ())| run.betas).collect::<Vec<_>>(), [Run::point(max), Run::point(max)]);
            assert_eq!(placed_entries(&placed), [(max, 7), (max, max)]);
            assert_eq!(parked.first(), Some((max - 3, Reading::Own)));
            assert_eq!(parked.runs.iter().map(|r| r.betas).collect::<Vec<_>>(), [Run::new(max - 3, max - 1)]);
        }
    }
}
