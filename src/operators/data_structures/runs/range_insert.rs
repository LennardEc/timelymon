//! Inserting the betas of transmitted ranges a run of betas at a time.
//!
//! An operator receives its operand's verdicts as ranges of time points. A
//! structure's per-point insert takes one beta ([`RangeInsert::insert_one`]);
//! the driver here ([`insert_ranges`]) takes whole ranges and hands the
//! structure either one beta, as the per-point insert takes it, or a run of
//! betas that the per-point insert would treat alike, in one step. Which runs
//! are alike is the structure's own rule ([`RangeInsert::run_from`]); by
//! default there are none, and every beta goes in on its own, which is the
//! per-point path ([`PerPoint`]).
//!
//! The rule every structure keeps: inserting ranges through the driver leaves
//! the same state, and emits every position as often, as inserting their time
//! points one by one, ascending, ranges in order. An alike run may always end
//! earlier than it could: that costs time, never a verdict. A skipped run
//! leaves nothing behind, so the driver inserts nothing for it.
//!
//! A structure with a run list ([`RecordInsert`]) takes a beta in three
//! steps: it places the beta (its record goes into the run list, it parks,
//! or it drops, [`Placement`]), folds what the beta changes besides its
//! lists, and then puts the record into the run list ([`insert_run`]) or
//! parks the beta; a run of placed betas whose records each extend one run
//! of the list alone goes in by the records of its first and its last beta
//! ([`extend_alone`]), and a run of betas that park alike, or drop, goes in
//! as one run. SINCE, UNTIL and their negations do so per subscriber,
//! through a view of the fields of the key that its subscribers share and of
//! the subscriber's own entry ([`Subscriber`], [`SubscriberKey`]); a beta of
//! a subscriber without an entry goes in on its own, through the per-point
//! insert, which creates the entry ([`SubscriberBetas`]). The parked betas of
//! SINCE and UNTIL that a release placed go into the run list the same way
//! ([`insert_released`]).

use crate::building_blocks::fast_hash::FastMap;
use crate::core::gallop::prefix_end;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::runs::fold::{extend_alone, extended, extends_alone, insert_run, meets, InsertRules};
use crate::operators::data_structures::runs::parked::{alike_answers, Parked, ParkedBound, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::runs::record::{CheckedRuns, RunRecord};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use std::marker::PhantomData;
use std::ops::Range;

/// What every beta of an alike run does when the per-point insert takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AlikeKind {
    /// It extends one run of the structure's run list, the one at index `at`,
    /// and touches no other run.
    Extend { at: usize },
    /// It waits for a timestamp or an alpha.
    Park,
    /// It can hold at no position.
    Drop,
    /// It leaves nothing behind: whatever it changes, the beta right after
    /// the run changes again, or it changes nothing. The driver inserts
    /// nothing for it.
    Skip,
}

/// A run of betas that the per-point insert treats alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Alike {
    pub betas: Run,
    pub kind: AlikeKind,
}

/// A structure that takes a range of betas an alike run at a time.
///
/// Between two alike runs the per-point insert takes one beta.
pub(crate) trait RangeInsert {
    /// The beta at `tp`, as the per-point insert takes it.
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>>;

    /// The longest run of betas that starts at `from`, ends at `to` at the
    /// latest and that the per-point insert would treat alike, or `None` when
    /// the beta at `from` goes in on its own. By default every beta goes in
    /// on its own.
    fn run_from(&mut self, _from: usize, _to: usize, _obs: &mut ObservationSequence) -> Option<Alike> {
        None
    }

    /// The betas of an alike run that `run_from` returned, unless it is a
    /// skipped run. By default they go in one by one, which every alike run
    /// equals.
    fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        let Run { lo, hi } = a.betas;
        (lo..=hi).flat_map(|tp| self.insert_one(tp, obs)).collect()
    }

    /// Checks, before `insert_alike` takes it, that the run holds what its
    /// kind says on the state reached so far; a structure with range rules
    /// re-derives the per-point branch of its first and last beta here.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_alike(&mut self, _a: &Alike, _obs: &mut ObservationSequence) {}
}

/// The last of the parked members from `first` up to `last` up to which
/// `probe` answers as it answers the member at `first`, inside the piece of
/// `first` that `ObservationSequence::window_piece_end` gives for `offsets`
/// ([`alike_answers`]); and that answer, without what placing the members
/// needs, as the decide of [`Parked::release`] and [`Parked::drop_dead`]
/// answers. For a `probe` that reads the timestamp of a member's time point
/// and asks the timestamp queries about that timestamp plus each of
/// `offsets`, and that answers alike on a prefix of each piece.
pub(crate) fn alike_in_window_piece<P>(
    first: usize,
    last: usize,
    offsets: &[isize],
    obs: &mut ObservationSequence,
    mut probe: impl FnMut(usize, &mut ObservationSequence) -> Probe<P>,
) -> (usize, Probe<()>) {
    let end = obs.window_piece_end(first, last, offsets);
    alike_answers(first, end, &mut (), |tp, _| probe(tp, obs))
}

/// A decide for [`Parked::release`] and [`Parked::drop_dead`] on a list
/// without bounds that answers an alike run of members at a time, by
/// `alike`: `alike(first, last, interval, obs)` gives the last of the
/// members from `first` up to `last` that probe as the member at `first`
/// does under the window `interval` and the timestamps `obs` knows, and that
/// probe.
pub(crate) fn alike_run_by_run(
    alike: fn(usize, usize, TimeInterval, &mut ObservationSequence) -> (usize, Probe<()>),
    interval: TimeInterval,
    obs: &mut ObservationSequence,
) -> impl FnMut(Run, &mut ()) -> (usize, Probe<()>) + '_ {
    move |rest, _| alike(rest.lo, rest.hi, interval, obs)
}

/// The first time point that `insert_ranges` inserts for `ranges`.
pub(crate) fn first_time_point(ranges: &[TransmissionRange]) -> Option<usize> {
    ranges.iter().find_map(TransmissionRange::time_points).map(|r| r.lo)
}

/// The positions the betas of `ranges` emit when inserted as the per-point
/// insert takes them, one by one, ascending, ranges in order. A `Single` goes
/// straight to `insert_one`; the time points of a `Multiple`
/// (`TransmissionRange::time_points`, which `flatten_transmission_ranges`
/// walks too) are walked upwards, an alike run or a beta at a time.
pub(crate) fn insert_ranges<S: RangeInsert + ?Sized>(
    s: &mut S,
    ranges: &[TransmissionRange],
    obs: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if let [TransmissionRange::Single(tp)] = ranges {
        return s.insert_one(*tp, obs);
    }
    let mut out = Vec::new();
    for range in ranges {
        match *range {
            TransmissionRange::Single(tp) => out.extend(s.insert_one(tp, obs)),
            TransmissionRange::Multiple(..) => {
                if let Some(betas) = range.time_points() {
                    walk_range(s, betas, obs, &mut out);
                }
            }
        }
    }
    out
}

/// The betas in the run `betas`, upwards, an alike run or a beta at a time.
fn walk_range<S: RangeInsert + ?Sized>(
    s: &mut S,
    betas: Run,
    obs: &mut ObservationSequence,
    out: &mut Vec<Range<usize>>,
) {
    let Run { lo, hi } = betas;
    let mut at = lo;
    loop {
        // the last beta this step inserts
        let reached = match s.run_from(at, hi, obs) {
            Some(alike) => {
                let last = alike.betas.hi;
                #[cfg(any(test, debug_assertions, feature = "checks"))]
                {
                    assert!(
                        alike.betas.lo == at && last <= hi,
                        "alike run {alike:?} does not start at {at} inside [{lo}, {hi}]"
                    );
                    s.check_alike(&alike, obs);
                }
                if alike.kind != AlikeKind::Skip {
                    out.extend(s.insert_alike(alike, obs));
                }
                last
            }
            None => {
                out.extend(s.insert_one(at, obs));
                at
            }
        };
        if reached == hi {
            return;
        }
        at = reached + 1;
    }
}

/// A per-point insert as a [`RangeInsert`] that knows no alike runs: every
/// beta goes in on its own. The family traits' `insert_betas` run their
/// per-point insert through it until a structure has range rules of its own.
pub(crate) struct PerPoint<F>(pub(crate) F);

impl<F: FnMut(usize, &mut ObservationSequence) -> Vec<Range<usize>>> RangeInsert for PerPoint<F> {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.0)(tp, obs)
    }
}

/// What the per-point insert of a structure with a run list does with a
/// beta.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Placement<R, B> {
    /// Its record goes into the run list.
    Places(R),
    /// It waits in the parked list, with this bound.
    Parks(B),
    /// It can hold at no position.
    Drops,
}

impl<R> Placement<R, ()> {
    /// The placement of a beta that probes as `probe`: placed, its record,
    /// which `record` builds from what placing it needs, goes into the run
    /// list; waiting, it parks; dead, it drops.
    pub(crate) fn probed<P>(probe: Probe<P>, record: impl FnOnce(P) -> R) -> Self {
        match probe {
            Probe::Placed(p) => Placement::Places(record(p)),
            Probe::Waiting => Placement::Parks(()),
            Probe::Dead => Placement::Drops,
        }
    }
}

impl<R, B: ParkedBound> Placement<R, B> {
    /// What the beta at `tp`, placed so, does, without its record and with
    /// its bound in its one written form: the betas of a run that parks or
    /// drops alike are placed alike.
    fn kind(&self, tp: usize) -> Placement<(), B> {
        match self {
            Placement::Places(_) => Placement::Places(()),
            Placement::Parks(bound) => Placement::Parks(bound.normal(tp)),
            Placement::Drops => Placement::Drops,
        }
    }
}

impl Alike {
    /// The alike run from the first of `betas` on, all of which probe as
    /// `probe`: dead, they drop; waiting, they park; placed, they extend the
    /// run that `extends` finds for them, its index and the last of them that
    /// extends it alone, or the first goes in on its own when it finds none.
    /// A run of one beta goes in on its own.
    pub(crate) fn probed<P>(betas: Run, probe: Probe<P>, extends: impl FnOnce(P) -> Option<(usize, usize)>) -> Option<Alike> {
        let alike = match probe {
            Probe::Dead => Alike { betas, kind: AlikeKind::Drop },
            Probe::Waiting => Alike { betas, kind: AlikeKind::Park },
            Probe::Placed(p) => {
                let (at, last) = extends(p)?;
                Alike { betas: Run::new(betas.lo, last), kind: AlikeKind::Extend { at } }
            }
        };
        (alike.betas.hi > alike.betas.lo).then_some(alike)
    }
}

impl AlikeKind {
    /// Whether betas that probe as `probe` take this kind ([`Alike::probed`]).
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub(crate) fn fits<P>(self, probe: &Probe<P>) -> bool {
        matches!(
            (self, probe),
            (AlikeKind::Extend { .. }, Probe::Placed(_)) | (AlikeKind::Park, Probe::Waiting) | (AlikeKind::Drop, Probe::Dead)
        )
    }
}

/// A structure with a run list, whose per-point insert places the beta,
/// folds what the beta changes besides its lists, and then puts the beta's
/// record into the run list, parks the beta, or does nothing more.
pub(crate) trait RecordInsert {
    /// The records of the run list.
    type Record: RunRecord;
    /// The rules by which a record goes into the run list.
    type Rules: InsertRules<Self::Record>;
    /// What a parked beta keeps besides its time point.
    type Bound: ParkedBound;

    /// What the per-point insert does with the beta at `tp`, on what is known
    /// now.
    fn place(&mut self, tp: usize, obs: &mut ObservationSequence) -> Placement<Self::Record, Self::Bound>;

    /// What the beta at `tp`, placed as `p`, changes besides the run list and
    /// the parked list.
    fn fold(&mut self, tp: usize, p: &Placement<Self::Record, Self::Bound>);

    fn runs_mut(&mut self) -> &mut Vec<Self::Record>;

    /// The parked list; `None` for a structure that parks no beta.
    fn parked_mut(&mut self) -> Option<&mut Parked<Self::Bound>>;

    /// The last time point of `[from, to]` up to which the per-point insert
    /// gets the answers of the queries it asks for the betas from `from` on
    /// in one form, those about timestamps
    /// (`ObservationSequence::window_piece_end`) and those about the alpha
    /// runs (`PartialSequence::piece_end`): inside it their records rise with
    /// them, so whether each of them extends one run of the list alone holds
    /// on a prefix of it, and so does whether each parks with the bound of the
    /// beta at `from`, or drops, as that beta does. By default `from`: every
    /// beta goes in on its own.
    fn alike_until(&mut self, from: usize, _to: usize, _obs: &mut ObservationSequence) -> usize {
        from
    }

    /// The beta at `tp`, placed as `p`, goes in: the fold, then its record
    /// goes into the run list, it parks, or nothing more happens. Returns the
    /// positions emitted.
    fn insert_placed(&mut self, tp: usize, p: Placement<Self::Record, Self::Bound>) -> Vec<Range<usize>> {
        self.fold(tp, &p);
        match p {
            Placement::Places(record) => insert_run::<Self::Record, Self::Rules>(self.runs_mut(), record),
            Placement::Parks(bound) => {
                self.parked_mut().expect("a structure that parks betas").park(Run::point(tp), bound);
                Vec::new()
            }
            Placement::Drops => Vec::new(),
        }
    }
}

/// The per-point insert of a structure with a run list: the beta is placed,
/// then goes in as placed. Its alike runs, inside the piece that
/// `alike_until` gives, are runs of placed betas whose records each extend
/// one run of the list alone ([`extends_alone`]) and runs of betas that park
/// with one bound, or drop; every other beta goes in on its own.
impl<K: RecordInsert> RangeInsert for K {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        let p = self.place(tp, obs);
        self.insert_placed(tp, p)
    }

    /// Inside the piece that `alike_until` gives, found by a galloping
    /// search ([`prefix_end`]): the betas from `from` on that park, or drop,
    /// as the beta at `from` does; or the betas from `from` on that extend
    /// the run that the record of the beta at `from` extends alone, for as
    /// long as each next record does so on the run as the records before it
    /// left it ([`extended`]). A run of one beta goes in on its own.
    fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
        let end = self.alike_until(from, to, obs);
        if end == from {
            return None;
        }
        let placed = self.place(from, obs);
        let Placement::Places(first) = placed else {
            let placement = placed.kind(from);
            let last = prefix_end(from, end, |t| self.place(t, obs).kind(t) == placement);
            let kind = if matches!(placement, Placement::Parks(_)) { AlikeKind::Park } else { AlikeKind::Drop };
            return (last > from).then_some(Alike { betas: Run::new(from, last), kind });
        };
        let runs: &[K::Record] = self.runs_mut();
        let (at, branch) = meets(runs, &first).alone()?;
        if !extends_alone(runs, at, branch, &runs[at], &first) {
            return None;
        }
        let last = prefix_end(from, end, |t| {
            let (Placement::Places(before), Placement::Places(new)) = (self.place(t - 1, obs), self.place(t, obs)) else {
                return false;
            };
            let runs = self.runs_mut();
            let held = extended::<K::Record, K::Rules>(&runs[at], branch, &first, &before, &mut Vec::new());
            extends_alone(runs, at, branch, &held, &new)
        });
        (last > from).then_some(Alike { betas: Run::new(from, last), kind: AlikeKind::Extend { at } })
    }

    /// The fold takes in the first and the last beta, whose records and
    /// time points bound those of the betas between. The run of the list
    /// takes in an Extend run by the records of the two ([`extend_alone`]); a
    /// run that parks goes into the parked list as one run, with the bound
    /// its betas share in its one written form; a run that drops leaves
    /// nothing more.
    fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        let Run { lo, hi } = a.betas;
        let first = self.place(lo, obs);
        self.fold(lo, &first);
        let last = self.place(hi, obs);
        if hi > lo {
            self.fold(hi, &last);
        }
        match (a.kind, first, last) {
            (AlikeKind::Extend { at }, Placement::Places(first), Placement::Places(last)) => {
                let runs = self.runs_mut();
                let (_, branch) =
                    meets(runs, &first).alone().filter(|(met, _)| *met == at).expect("an Extend run meets its run alone");
                extend_alone::<K::Record, K::Rules>(runs, at, branch, first, last)
            }
            (AlikeKind::Park, Placement::Parks(bound), _) => {
                self.parked_mut().expect("a structure that parks betas").park(a.betas, bound.normal(lo));
                Vec::new()
            }
            (AlikeKind::Drop, Placement::Drops, _) => Vec::new(),
            _ => unreachable!("an alike run {a:?} whose betas are not placed as it says"),
        }
    }
}

/// Parked betas of a SINCE or UNTIL subscriber that a release placed, going
/// into the subscriber's run list: each with the record `record(tp, seq,
/// obs)` gives the member `tp` whose alpha stretch ends (SINCE) or starts
/// (UNTIL) at `seq`, as its bound says. The members share the bound, and a
/// record reads the timestamps that the member's window reads, `offsets`
/// from the member's own; inside a piece of those
/// (`ObservationSequence::window_piece_end`) the records rise with the
/// members.
struct Released<'a, R, I, F> {
    runs: &'a mut Vec<R>,
    bound: StretchBound,
    offsets: &'a [isize],
    record: F,
    rules: PhantomData<I>,
}

impl<R, I, F> RecordInsert for Released<'_, R, I, F>
where
    R: RunRecord,
    I: InsertRules<R>,
    F: FnMut(usize, usize, &mut ObservationSequence) -> R,
{
    type Record = R;
    type Rules = I;
    type Bound = ();

    fn place(&mut self, tp: usize, obs: &mut ObservationSequence) -> Placement<R, ()> {
        Placement::Places((self.record)(tp, self.bound.at(tp), obs))
    }

    /// A placed member changes nothing besides the run list.
    fn fold(&mut self, _tp: usize, _p: &Placement<R, ()>) {}

    fn runs_mut(&mut self) -> &mut Vec<R> {
        self.runs
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        None
    }

    fn alike_until(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> usize {
        obs.window_piece_end(from, to, self.offsets)
    }
}

/// The members of `placed`, a run of parked SINCE or UNTIL betas that a
/// release placed, go into the run list `runs` in ascending order, as the
/// per-point path inserts their records one by one, each the record that
/// `record` gives it ([`Released`]): members whose records each extend one
/// run of the list alone go in by the records of the first and the last.
/// Returns the positions emitted.
pub(crate) fn insert_released<R: RunRecord, I: InsertRules<R>>(
    runs: &mut Vec<R>,
    placed: ParkedRun<StretchBound>,
    offsets: &[isize],
    obs: &mut ObservationSequence,
    record: impl FnMut(usize, usize, &mut ObservationSequence) -> R,
) -> Vec<Range<usize>> {
    let mut released = Released { runs, bound: placed.bound, offsets, record, rules: PhantomData::<I> };
    insert_ranges(&mut released, &[placed.betas.into()], obs)
}

/// A subscriber's own entry in a SINCE, UNTIL, NOT SINCE or NOT UNTIL key:
/// its run list, its parked list where it keeps one, and the lowest and the
/// highest time point of its betas.
pub(crate) trait SubscriberEntry {
    type Record: RunRecord;
    type Bound: ParkedBound;

    /// An entry with no beta yet, whose run list has room for `records`
    /// records.
    fn with_room(records: usize) -> Self;

    fn runs_mut(&mut self) -> &mut Vec<Self::Record>;

    /// The parked list; `None` for an entry that parks no beta.
    fn parked_mut(&mut self) -> Option<&mut Parked<Self::Bound>>;

    /// The lowest and the highest time point of the subscriber's betas.
    fn tps_mut(&mut self) -> (&mut Option<usize>, &mut Option<usize>);
}

/// What the per-point insert does with a beta of a subscriber whose entry is
/// `E`.
type EntryPlacement<E> = Placement<<E as SubscriberEntry>::Record, <E as SubscriberEntry>::Bound>;

/// A SINCE, UNTIL, NOT SINCE or NOT UNTIL key: fields that all its
/// subscribers share (the alpha runs, the interval, a ceiling), and one entry
/// per subscriber. A subscriber's betas go in through a [`Subscriber`] view
/// of both.
pub(crate) trait SubscriberKey: Sized {
    type Entry: SubscriberEntry;
    /// The rules by which a record goes into a subscriber's run list.
    type Rules: InsertRules<<Self::Entry as SubscriberEntry>::Record>;
    /// The shared fields, as a subscriber's betas read and fold them.
    type Shared<'a>
    where
        Self: 'a;

    /// The shared fields and the subscribers' entries, borrowed apart.
    fn split(&mut self) -> (Self::Shared<'_>, &mut FastMap<Valuation, Self::Entry>);

    /// What the per-point insert does with the beta at `tp` of a subscriber.
    fn place(shared: &Self::Shared<'_>, tp: usize, obs: &mut ObservationSequence) -> EntryPlacement<Self::Entry>;

    /// What the beta at `tp`, placed as `p`, changes in the shared fields; by
    /// default nothing.
    fn fold(_shared: &mut Self::Shared<'_>, _tp: usize, _p: &EntryPlacement<Self::Entry>) {}

    /// [`RecordInsert::alike_until`] for the betas of a subscriber, whose
    /// records read the shared fields and the timestamps; by default `from`.
    fn alike_until(_shared: &Self::Shared<'_>, from: usize, _to: usize, _obs: &mut ObservationSequence) -> usize {
        from
    }

    /// What the key does once betas of the subscriber `tuple` went in, after
    /// each beta the per-point insert takes and each alike run; by default
    /// nothing.
    fn after_insert(&mut self, _tuple: &Valuation) {}

    /// The beta at `tp` of the subscriber `tuple`, as the per-point insert
    /// takes it, through the subscriber's view, then `after_insert`. The
    /// first beta of a subscriber goes into a new entry, which the subscriber
    /// keeps unless the beta drops; its run list has room for the one record
    /// that the beta brings, if it brings one.
    fn insert_subscriber_beta(&mut self, tuple: &Valuation, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        let out = 'insert: {
            {
                let (key, subscribers) = self.split();
                if let Some(entry) = subscribers.get_mut(tuple) {
                    break 'insert Subscriber::<Self> { key, entry }.insert_one(tp, obs);
                }
            }
            let p = Self::place(&self.split().0, tp, obs);
            let keeps = !matches!(p, Placement::Drops);
            let mut entry = Self::Entry::with_room(usize::from(matches!(p, Placement::Places(_))));
            let out = Subscriber::<Self> { key: self.split().0, entry: &mut entry }.insert_placed(tp, p);
            if keeps {
                self.split().1.insert(tuple.clone(), entry);
            }
            out
        };
        self.after_insert(tuple);
        out
    }
}

/// One subscriber of a key, as its betas go in: the fields of the key that
/// all its subscribers share, and the subscriber's own entry.
pub(crate) struct Subscriber<'a, K: SubscriberKey + 'a> {
    key: K::Shared<'a>,
    entry: &'a mut K::Entry,
}

impl<'a, K: SubscriberKey + 'a> RecordInsert for Subscriber<'a, K> {
    type Record = <K::Entry as SubscriberEntry>::Record;
    type Rules = K::Rules;
    type Bound = <K::Entry as SubscriberEntry>::Bound;

    fn place(&mut self, tp: usize, obs: &mut ObservationSequence) -> EntryPlacement<K::Entry> {
        K::place(&self.key, tp, obs)
    }

    /// The shared fields fold the beta as the key says; the subscriber's
    /// lowest and highest time point take in every beta that does not drop.
    fn fold(&mut self, tp: usize, p: &EntryPlacement<K::Entry>) {
        K::fold(&mut self.key, tp, p);
        if !matches!(p, Placement::Drops) {
            let (lowest, highest) = self.entry.tps_mut();
            *lowest = min_tp(*lowest, tp);
            *highest = max_tp(*highest, tp);
        }
    }

    fn runs_mut(&mut self) -> &mut Vec<Self::Record> {
        self.entry.runs_mut()
    }

    fn parked_mut(&mut self) -> Option<&mut Parked<Self::Bound>> {
        self.entry.parked_mut()
    }

    fn alike_until(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> usize {
        K::alike_until(&self.key, from, to, obs)
    }
}

/// The betas of the subscriber `tuple` of a key, as the range-insert driver
/// takes them.
pub(crate) struct SubscriberBetas<'a, K> {
    pub(crate) key: &'a mut K,
    pub(crate) tuple: &'a Valuation,
}

/// A beta of a subscriber without an entry goes in on its own, through the
/// per-point insert, which creates the entry
/// ([`SubscriberKey::insert_subscriber_beta`]). Once the subscriber has an
/// entry, its alike runs are those of its view ([`Subscriber`]).
impl<K: SubscriberKey> RangeInsert for SubscriberBetas<'_, K> {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.key.insert_subscriber_beta(self.tuple, tp, obs)
    }

    fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
        let (key, subscribers) = self.key.split();
        let entry = subscribers.get_mut(self.tuple)?;
        Subscriber::<K> { key, entry }.run_from(from, to, obs)
    }

    fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        let (key, subscribers) = self.key.split();
        let entry = subscribers.get_mut(self.tuple).expect("an alike run of a subscriber with an entry");
        let out = Subscriber::<K> { key, entry }.insert_alike(a, obs);
        self.key.after_insert(self.tuple);
        out
    }
}

/// The betas of `ranges` for the subscriber `tuple` of `key`, an alike run of
/// them at a time ([`SubscriberBetas`]); the key's run lists are checked
/// afterwards, as after every operation that changes them.
#[track_caller]
pub(crate) fn insert_subscriber_betas<K: SubscriberKey + CheckedRuns>(
    key: &mut K,
    tuple: &Valuation,
    ranges: &[TransmissionRange],
    obs: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let out = insert_ranges(&mut SubscriberBetas { key: &mut *key, tuple }, ranges, obs);
    key.checked(out)
}

/// The positions of `out`, each with how often it was emitted: a range
/// insert must emit them as the per-point insert does, as a multiset.
#[cfg(test)]
pub(crate) fn emitted_multiset(out: &[Range<usize>]) -> std::collections::BTreeMap<usize, usize> {
    let mut m = std::collections::BTreeMap::new();
    for t in out.iter().flat_map(|r| r.clone()) {
        *m.entry(t).or_insert(0) += 1;
    }
    m
}

#[cfg(test)]
mod tests {
    //! The driver against model structures whose alike runs are found by
    //! brute force: every beta on its own, maximal alike runs, and alike runs
    //! cut at random points must all equal the per-point path, state and
    //! emitted multiset.
    use super::*;
    use crate::core::run::RunSet;
    use crate::operators::data_structures::observation_sequence::TimeSeq;
    use crate::operators::data_structures::runs::parked::Parked;
    use crate::types::TransmissionRange::{Multiple, Single};
    use std::collections::BTreeMap;

    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    /// What the model does with a beta.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Fate {
        /// It covers the positions `[x, y]`.
        Place(usize, usize),
        Park,
        Drop,
    }

    /// How the models' `run_from` answers.
    #[derive(Clone, Copy, Debug)]
    enum Runs {
        None,
        Maximal,
        /// Maximal, then cut at a random length.
        Cut(u64),
    }

    /// A structure with runs of covered positions, a parked list and a fold:
    /// a placed beta adds its positions and emits the ones not yet covered,
    /// a parked beta waits, a dropped beta only moves the fold. Its alike
    /// runs are runs of parked or of dropped betas.
    #[derive(Clone)]
    struct Model {
        fates: BTreeMap<usize, Fate>,
        covered: RunSet,
        parked: Parked,
        highest_beta: Option<usize>,
        runs: Runs,
        /// Betas taken in Park or Drop runs of more than one.
        aside: usize,
        /// Betas taken in Extend runs of more than one.
        extended: usize,
    }

    impl Model {
        fn fate(&self, tp: usize) -> Fate {
            self.fates.get(&tp).copied().unwrap_or(Fate::Drop)
        }

        fn state(&self) -> (Vec<Run>, Parked, Option<usize>) {
            (self.covered.as_slice().to_vec(), self.parked.clone(), self.highest_beta)
        }

        fn fold(&mut self, hi: usize) {
            self.highest_beta = Some(self.highest_beta.map_or(hi, |h| h.max(hi)));
        }

        /// `last`, or a random point of `from..=last` when the runs are cut.
        fn cut(&self, from: usize, last: usize, salt: u64) -> usize {
            match self.runs {
                Runs::Cut(seed) => from + Lcg(seed ^ salt).below(last - from + 1),
                _ => last,
            }
        }
    }

    impl RangeInsert for Model {
        fn insert_one(&mut self, tp: usize, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            self.fold(tp);
            match self.fate(tp) {
                Fate::Place(x, y) => {
                    let new: Vec<Range<usize>> = self.covered.gaps_in(x, y + 1).map(|r| r.lo..r.hi + 1).collect();
                    self.covered.insert(Run::new(x, y));
                    new
                }
                Fate::Park => {
                    self.parked.park(Run::point(tp), ());
                    vec![]
                }
                Fate::Drop => vec![],
            }
        }

        fn run_from(&mut self, from: usize, to: usize, _obs: &mut ObservationSequence) -> Option<Alike> {
            let kind = match self.fate(from) {
                Fate::Park => AlikeKind::Park,
                Fate::Drop => AlikeKind::Drop,
                Fate::Place(..) => return None,
            };
            if let Runs::None = self.runs {
                return None;
            }
            let mut last = from;
            while last < to && self.fate(last + 1) == self.fate(from) {
                last += 1;
            }
            let last = self.cut(from, last, from as u64);
            Some(Alike { betas: Run::new(from, last), kind })
        }

        fn insert_alike(&mut self, a: Alike, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            let Run { lo, hi } = a.betas;
            if hi > lo {
                self.aside += hi - lo + 1;
            }
            self.fold(hi);
            match a.kind {
                AlikeKind::Park => self.parked.park(a.betas, ()),
                AlikeKind::Drop => {}
                AlikeKind::Extend { .. } | AlikeKind::Skip => unreachable!("the model finds no {a:?}"),
            }
            vec![]
        }
    }

    /// The model with Extend runs too: placed betas whose positions extend
    /// one covered run, each starting inside the run as the betas before it
    /// left it and none reaching the next run, go in as one extension of
    /// that run.
    struct ExtendModel(Model);

    impl ExtendModel {
        /// The index of the covered run that the beta at `from` extends
        /// alone, and the last beta up to `to` until which the betas extend
        /// only that run: each covers positions that start inside the run, as
        /// the betas before it left it, or right after it, and stay below the
        /// next run.
        fn extension_from(&self, from: usize, to: usize) -> Option<(usize, usize)> {
            let Fate::Place(x, y) = self.0.fate(from) else { return None };
            let runs = self.0.covered.as_slice();
            let at = runs.partition_point(|r| r.hi.saturating_add(1) < x);
            let run = *runs.get(at)?;
            let next = runs.get(at + 1).map(|r| r.lo);
            let extends = |top: usize, (x, y): (usize, usize)| {
                run.lo <= x && x <= top.saturating_add(1) && next.map_or(true, |n| y.saturating_add(1) < n)
            };
            if !extends(run.hi, (x, y)) {
                return None;
            }
            let mut top = run.hi.max(y);
            let mut last = from;
            while last < to {
                let Fate::Place(x, y) = self.0.fate(last + 1) else { break };
                if !extends(top, (x, y)) {
                    break;
                }
                top = top.max(y);
                last += 1;
            }
            Some((at, last))
        }
    }

    impl RangeInsert for ExtendModel {
        fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            self.0.insert_one(tp, obs)
        }

        fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
            if let Runs::None = self.0.runs {
                return None;
            }
            let Some((at, last)) = self.extension_from(from, to) else {
                return self.0.run_from(from, to, obs);
            };
            let last = self.0.cut(from, last, (from as u64).rotate_left(7));
            Some(Alike { betas: Run::new(from, last), kind: AlikeKind::Extend { at } })
        }

        fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            let AlikeKind::Extend { at } = a.kind else {
                return self.0.insert_alike(a, obs);
            };
            // one step: the run at `at` takes the highest position the betas
            // cover, and the positions above its old end are new
            let Run { lo, hi } = a.betas;
            if hi > lo {
                self.0.extended += hi - lo + 1;
            }
            let y = (lo..=hi)
                .map(|tp| match self.0.fate(tp) {
                    Fate::Place(_, y) => y,
                    fate => unreachable!("an Extend run over {fate:?}"),
                })
                .max()
                .unwrap();
            self.0.fold(hi);
            let run = self.0.covered.as_slice()[at];
            if y <= run.hi {
                return vec![];
            }
            self.0.covered.insert(Run::new(run.lo, y));
            vec![run.hi + 1..y + 1]
        }

        fn check_alike(&mut self, a: &Alike, _obs: &mut ObservationSequence) {
            if let AlikeKind::Extend { at } = a.kind {
                assert_eq!(
                    self.extension_from(a.betas.lo, a.betas.hi),
                    Some((at, a.betas.hi)),
                    "{a:?} is not an extension of one run"
                );
            }
        }
    }

    /// A random fate table on 0..n: runs of placed betas whose windows move
    /// with them, parked and dropped runs, and some scattered windows.
    fn fates(rng: &mut Lcg, n: usize) -> BTreeMap<usize, Fate> {
        let mut fates = BTreeMap::new();
        let mut t = 0;
        while t < n {
            let len = 1 + rng.below(5);
            let kind = rng.below(4);
            let base = rng.below(3);
            for k in 0..len.min(n - t) {
                let tp = t + k;
                let fate = match kind {
                    0 => Fate::Park,
                    1 => Fate::Drop,
                    2 => Fate::Place(tp + base, tp + base + rng.below(3)),
                    _ => {
                        let x = rng.below(n + 4);
                        Fate::Place(x, x + rng.below(4))
                    }
                };
                fates.insert(tp, fate);
            }
            t += len;
        }
        fates
    }

    fn ranges(rng: &mut Lcg, n: usize) -> Vec<TransmissionRange> {
        (0..1 + rng.below(3))
            .map(|_| {
                let lo = rng.below(n);
                let hi = lo + rng.below(n - lo);
                if lo == hi && rng.below(2) == 0 {
                    Single(lo)
                } else {
                    Multiple(lo, hi)
                }
            })
            .collect()
    }

    #[test]
    fn stretches_of_every_length_equal_the_per_point_path() {
        let mut obs = ObservationSequence::init();
        // betas taken in alike runs of more than one: parked or dropped, and
        // placed
        let (mut aside, mut placed) = (0, 0);
        for seed in 0..4000u64 {
            let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let n = 4 + rng.below(14);
            let base = Model {
                fates: fates(&mut rng, n),
                covered: RunSet::new(),
                parked: Parked::new(),
                highest_beta: None,
                runs: Runs::None,
                aside: 0,
                extended: 0,
            };
            // earlier betas, one by one
            let mut start = base.clone();
            for _ in 0..rng.below(4) {
                let tp = rng.below(n);
                start.insert_one(tp, &mut obs);
            }
            let script: Vec<Vec<TransmissionRange>> = (0..1 + rng.below(3)).map(|_| ranges(&mut rng, n)).collect();
            // the reference: each time point on its own, ranges in order,
            // each range ascending
            let mut reference = start.clone();
            let mut want = Vec::new();
            for record in &script {
                for range in record {
                    for tp in range.start()..=range.end() {
                        want.extend(reference.insert_one(tp, &mut obs));
                    }
                }
            }
            for runs in [Runs::None, Runs::Maximal, Runs::Cut(seed)] {
                let mut model = start.clone();
                model.runs = runs;
                let mut extend = ExtendModel(start.clone());
                extend.0.runs = runs;
                let (mut got, mut got_extend) = (Vec::new(), Vec::new());
                for record in &script {
                    got.extend(insert_ranges(&mut model, record, &mut obs));
                    got_extend.extend(insert_ranges(&mut extend, record, &mut obs));
                }
                let ctx = format!("seed {seed}, {runs:?}, script {script:?}");
                assert_eq!(model.state(), reference.state(), "state: {ctx}");
                assert_eq!(emitted_multiset(&got), emitted_multiset(&want), "emitted: {ctx}");
                assert_eq!(extend.0.state(), reference.state(), "state with extensions: {ctx}");
                assert_eq!(emitted_multiset(&got_extend), emitted_multiset(&want), "emitted with extensions: {ctx}");
                if let Runs::None = runs {
                    // the per-point path emits the same vector, in order
                    assert_eq!(got, want, "per-point vector: {ctx}");
                    assert_eq!(got_extend, want, "per-point vector: {ctx}");
                    assert_eq!(model.aside + extend.0.aside + extend.0.extended, 0, "{ctx}");
                }
                aside += model.aside;
                placed += extend.0.extended;
            }
        }
        assert!(aside > 10_000 && placed > 10_000, "betas in alike runs: {aside} parked or dropped, {placed} placed");
    }

    /// A single time point goes straight to `insert_one`; the first time
    /// point of the ranges is the first the driver inserts.
    #[test]
    fn singles_and_first_time_points() {
        let mut obs = ObservationSequence::init();
        let mut seen = Vec::new();
        let out = insert_ranges(
            &mut PerPoint(|tp, _: &mut ObservationSequence| {
                seen.push(tp);
                vec![tp..tp + 1]
            }),
            &[Single(3), Multiple(5, 7), Single(1)],
            &mut obs,
        );
        assert_eq!(seen, [3, 5, 6, 7, 1]);
        assert_eq!(out, [3..4, 5..6, 6..7, 7..8, 1..2]);
        assert_eq!(first_time_point(&[Multiple(4, 6), Single(1)]), Some(4));
        assert_eq!(first_time_point(&[Multiple(6, 4), Single(1)]), Some(1));
        assert_eq!(first_time_point(&[]), None);
        assert_eq!(first_time_point(&[Single(usize::MAX)]), Some(usize::MAX));
    }

    /// A range ending at `usize::MAX` holds no beta in a build without
    /// overflow checks (`TransmissionRange::time_points`), as
    /// `flatten_transmission_ranges` gives.
    #[cfg(not(debug_assertions))]
    #[test]
    fn a_range_to_the_top_of_the_domain_holds_no_beta_as_flatten_gives() {
        let mut obs = ObservationSequence::init();
        let ranges = vec![Multiple(5, usize::MAX), Single(usize::MAX)];
        let mut seen = Vec::new();
        insert_ranges(
            &mut PerPoint(|tp, _: &mut ObservationSequence| {
                seen.push(tp);
                vec![]
            }),
            &ranges,
            &mut obs,
        );
        assert_eq!(seen, crate::types::flatten_transmission_ranges(ranges.clone()));
        assert_eq!(first_time_point(&ranges), Some(usize::MAX));
    }
}
