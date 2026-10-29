//! NOT SINCE as a `Family` of `TemporalOp`.
//!
//! A key is the alpha's tuple; a beta is stored under the columns it shares
//! with the alpha (`rhs_key`) and emits for its own tuple. A time message
//! reaches no key: the operator resolves its pending betas after every
//! activation's input (`resolve`), by walking the agenda, which files the keys
//! with a pending subscriber at their earliest pending time point, up to the
//! left operand's settled cut (a window from a above 0: the left operand's
//! and the time input's). A key with no pending subscriber emits nothing
//! and stays out of the agenda. An alpha changes no subscriber, so it cannot
//! move its key's slot. [0,*) reads no timestamp: its time points stay
//! unnamed.
//!
//! For a sink that reads membership (`Sink::reads_membership`)
//! the same records answer where each subscriber holds instead, and nothing
//! is extended (`past_neg_since::membership`). A key is told to the sink when
//! a fact reaches it, and visited again only where one of its stops can
//! become known: the agenda files it there (`NotSinceKey::next_change`), and
//! a timestamp beyond a record's deadline asks it again (`MembershipDue`). Its
//! clean-up is the sink's release: what stopped below it goes.

use std::borrow::Cow;
use std::collections::BTreeMap;

use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
    init_overlap_free_partial_neg_since, OverlapFreePartialSequencesPast,
};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::due_clean::DueStates;
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::past_temporal::since_due::SinceDue;
use crate::operators::skipped_sweep::SweepState;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::{SettledView, TimedView};
use crate::state::agenda::{AgendaSlot, Banded, Stale};
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct NotSince {
    interval: TimeInterval,
    /// The key of a beta: its columns the alpha shares, in their order; a
    /// position past the tuple is left out.
    rhs_key: Projection,
    /// [a,b] and [a,*): resolving a pending beta can move a run's lowest
    /// output down, and with it the key's due window.
    lowers: bool,
    /// The sink reads membership (module doc).
    membership: bool,
    /// In the membership mode, the sink asks where a valuation holds
    /// (`Family::holds`) instead of being told: the keys tell nothing and are
    /// filed nowhere, and a sweep prunes them all.
    asked: bool,
}

impl NotSince {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotSince { interval, rhs_key, lowers: interval.get_start() > 0, membership: false, asked: false }
    }

    /// For a sink that reads membership.
    pub(crate) fn membership(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotSince { membership: true, ..Self::new(interval, rhs_key) }
    }

    /// For a sink that asks where a valuation holds.
    pub(crate) fn asked(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotSince { membership: true, asked: true, ..Self::new(interval, rhs_key) }
    }

    /// Tells the sink where the subscribers of `key` hold (`tuple`'s alone,
    /// or all), and files the key where a stop can next become known.
    fn tell<K: Sink>(&self, key: &Valuation, state: &mut NotSinceKey, tuple: Option<&Valuation>, cx: &mut Cx<'_, NotSinceDue, K>) {
        let told = state.seq.membership(tuple, cx.obs);
        for (tuple, holding) in told.holding {
            cx.membership(&tuple, holding);
        }
        // The earliest deadline is filed once: when it passes, the key is
        // asked again and files the next. A beta told alone can only add an
        // earlier one.
        let deadline = match tuple {
            None => told.deadline,
            Some(_) => match (state.deadline, told.deadline) {
                (Some(was), Some(now)) => Some(was.min(now)),
                (was, now) => was.or(now),
            },
        };
        if deadline != state.deadline {
            if let Some(d) = deadline {
                cx.due.membership().deadlines.entry(d).or_default().push(key.clone());
            }
            state.deadline = deadline;
        }
        state.next_change = match (tuple, state.next_change, told.next_change) {
            (None, _, next) => next,
            (Some(_), Some(was), Some(next)) => Some(was.min(next)),
            (Some(_), was, next) => was.or(next),
        };
        if tuple.is_none() {
            state.prunable = told.first_stop;
        }
    }
}

/// A NOT SINCE key's state: its records, and in the membership mode where the
/// key is filed and from where a sweep can drop something.
pub(crate) struct NotSinceKey {
    seq: Box<dyn OverlapFreePartialSequencesPast>,
    membership: bool,
    /// The membership mode: the lowest time point from which a stop of the
    /// key can become known (0: ask the key now).
    next_change: Option<usize>,
    /// The membership mode: the deadline the key is filed under
    /// (`Membership::deadline`).
    deadline: Option<usize>,
    /// The membership mode: once the sink released beyond it, a sweep can
    /// drop a record of the key (`Membership::first_stop`, as last told or
    /// pruned; a beta told since only makes it early).
    prunable: Option<usize>,
}

impl AgendaSlot for NotSinceKey {
    fn slot(&self) -> Option<usize> {
        if self.membership {
            self.next_change
        } else {
            self.seq.slot()
        }
    }
}

/// A NOT SINCE key is never swept, so it rejects no band.
impl Banded for NotSinceKey {
    fn band_reject(&self, _lo: usize, _hi: usize) -> bool {
        false
    }
}

/// A NOT SINCE key is never swept; were it, the check would compare its slot
/// and every subscriber's extent.
impl SweepState for NotSinceKey {
    type State = (Option<usize>, Vec<(usize, usize, usize)>);
    fn sweep_state(&mut self) -> Self::State {
        let mut subscribers = self.seq.get_information(None);
        subscribers.sort_unstable();
        (self.slot(), subscribers)
    }
}

type Records = dyn OverlapFreePartialSequencesPast;

/// The due windows reach the records of a key.
impl DueStates<Records> for KeyedStore<Vec<Constant>, NotSinceKey> {
    fn visit(&mut self, key: &Vec<Constant>, f: impl FnOnce(&mut Records) -> bool) -> Option<bool> {
        self.retain_key(key, |state| f(state.seq.as_mut()))
    }
}

/// The due windows of NOT SINCE (`SinceDue`), or in the membership mode the
/// deadlines that refile a key (`MembershipDue`).
pub(crate) enum NotSinceDue {
    Windows(SinceDue),
    Membership(MembershipDue),
}

impl NotSinceDue {
    fn windows(&mut self) -> &mut SinceDue {
        match self {
            NotSinceDue::Windows(due) => due,
            NotSinceDue::Membership(_) => unreachable!("a NOT SINCE in the membership mode has no due windows"),
        }
    }

    fn membership(&mut self) -> &mut MembershipDue {
        match self {
            NotSinceDue::Membership(due) => due,
            NotSinceDue::Windows(_) => unreachable!("a NOT SINCE with due windows reads no membership"),
        }
    }
}

/// The membership mode's schedule: the keys whose record waits for a time
/// point dated beyond its deadline ts(tp) + b, by deadline (an entry whose
/// record moved on only costs a visit), the keys a passed deadline asks
/// again in the next resolve, and the work since the last sweep over every
/// key with the keys that sweep left: the next one comes once the work
/// reaches them, so a sweep costs what came since and what it kept, also
/// where nearly every fact brings a key.
#[derive(Default)]
pub(crate) struct MembershipDue {
    deadlines: BTreeMap<usize, Vec<Valuation>>,
    asked: Vec<Valuation>,
    work: usize,
    kept: usize,
}

type NotSinceState = NotSinceKey;

impl Family for NotSince {
    type State = NotSinceState;
    type Due = NotSinceDue;
    type Swept = ();
    /// The settled set of the time input and both data inputs.
    const INPUTS: InputSet = InputSet::DATA;

    fn new_state(&self) -> Self::State {
        let mut seq = init_overlap_free_partial_neg_since(self.interval);
        if self.membership {
            seq.compact_alphas();
        }
        NotSinceKey { seq, membership: self.membership, next_change: None, deadline: None, prunable: None }
    }

    fn reads_timestamps(&self) -> bool {
        !(self.interval.is_infinite() && self.interval.get_start() == 0)
    }

    /// In the membership mode an alpha can stop a record, which files its
    /// key.
    fn moves_slot(&self, port: Port) -> bool {
        (self.membership && !self.asked) || port == Port::Beta
    }

    fn store_key<'t>(&self, port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        match port {
            Port::Alpha => Cow::Borrowed(tuple),
            Port::Beta => Cow::Owned(self.rhs_key.gather(tuple)),
        }
    }

    fn on_fact<K: Sink>(
        &self,
        port: Port,
        key: &Valuation,
        tuple: &Valuation,
        state: &mut Self::State,
        entry: Entry,
        ranges: Vec<TransmissionRange>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        if self.membership {
            // An alpha can stop every subscriber of the key; a beta changes
            // its own. Each fact is work towards the next sweep.
            cx.due.membership().work += 1;
            match port {
                Port::Alpha => {
                    state.seq.insert_alphas(&ranges, cx.obs);
                    state.seq.compact_alphas();
                    if !self.asked {
                        self.tell(key, state, None, cx);
                    }
                }
                Port::Beta => {
                    state.seq.insert_betas(tuple, &ranges, cx.obs);
                    if !self.asked {
                        self.tell(key, state, Some(tuple), cx);
                    }
                }
            }
            return;
        }
        let seq = &mut state.seq;
        match port {
            // A new key is filed. An alpha ends every run below it, which is
            // dead once it is settled: the key's window ends there at the
            // latest.
            Port::Alpha => {
                let first_alpha = seq.insert_alphas(&ranges, cx.obs);
                if entry == Entry::New {
                    cx.due.windows().file(key.clone(), &seq.due_state(None), cx.obs);
                } else if let Some(first) = first_alpha {
                    cx.due.windows().alpha_arrived(key, &seq.due_state(None), first, cx.obs);
                }
            }
            // A new subscriber can lower the key's earliest pending time point,
            // or give a key its first. A new key is filed; a beta moves an
            // existing key's window down by its own subscriber's items alone.
            Port::Beta => {
                let verdicts = seq.insert_betas(tuple, &ranges, cx.obs);
                match entry {
                    Entry::New => cx.due.windows().file(key.clone(), &seq.due_state(None), cx.obs),
                    Entry::Existing => cx.due.windows().lower(key, &seq.due_state(Some(tuple)), cx.obs),
                }
                cx.put(tuple.clone(), verdicts);
            }
        }
    }

    /// The pending betas the left operand's settled set lets go (a window
    /// from a above 0: the left operand's and the time input's), per record:
    /// `compute_sats` asks the cut for a bound per satisfaction entry,
    /// relative to that entry's own evidence window, so a gap holds back
    /// exactly the records whose window crosses it. The cut's eos is the
    /// highest time point any input named. The walk reads the agenda in place
    /// up to the cut's scan end and refiles the keys whose slot moved; a stale
    /// entry (the clean-up dropped the key) leaves the agenda. [a,b], [a,*): a
    /// run whose lowest output moved down moves the key's window with it.
    ///
    /// In the membership mode every key filed is asked again. Once the work
    /// since the last sweep reaches the number of keys, every key drops what
    /// stopped below the sink's release, and the keys left with nothing go.
    fn resolve<K: Sink>(&self, store: &mut KeyedStore<Valuation, Self::State>, cx: &mut Cx<'_, Self::Due, K>) {
        if self.membership {
            let released = cx.released();
            let mut visits = 0;
            // The keys a passed deadline asks (one asked twice is only asked
            // twice), then those filed where a stop may become known.
            let asked = std::mem::take(&mut cx.due.membership().asked);
            for key in &asked {
                visits += 1;
                store.retain_key(key, |state| {
                    self.tell(key, state, None, cx);
                    true
                });
            }
            store.walk_through(usize::MAX, Stale::Drop, |key, state| {
                visits += 1;
                self.tell(key, state, None, cx);
            });
            let due = cx.due.membership();
            due.work += visits;
            if due.work >= due.kept.max(1024) {
                due.work = 0;
                let mut lowest: Option<usize> = None;
                store.retain(|_, state| {
                    // Only a key with a stop at or below the release can drop
                    // anything; a key that tells nothing has no such hint.
                    let mut keep = true;
                    if self.asked || state.prunable.is_some_and(|p| p <= released) {
                        let (clean, prunable) = state.seq.prune_membership(released, cx.obs);
                        keep = clean == CleanUp::Keep;
                        state.prunable = prunable;
                    }
                    if keep {
                        lowest = match (lowest, state.seq.slot()) {
                            (Some(l), Some(s)) => Some(l.min(s)),
                            (l, s) => l.or(s),
                        };
                    }
                    keep
                });
                cx.due.membership().kept = store.len();
                // The timestamps below the lowest record left and the release
                // are read no more, but for the dated time point that bounds
                // the first one without a timestamp above them.
                let from = lowest.map_or(released, |l| l.min(released));
                if let Some(dated) = cx.obs.undated_run_below(from + 1).checked_sub(1) {
                    cx.obs.clean_up_tp(dated);
                }
            }
            return;
        }
        // A window from a above 0 reads its run's first output off the
        // timestamps once, and later passes only extend the run upwards. So
        // its alphas are read only where the time input has settled them
        // too: every time point there has its timestamp, also one whose time
        // message trailed the alphas, which could still lie in the window.
        let (ports, clocks) = (cx.ports, cx.clocks);
        let timed;
        let settled = if self.interval.get_start() > 0 {
            timed = SettledView::union(&[&ports[0], &clocks.time_view]);
            &timed
        } else {
            &ports[0]
        };
        let cut = settled.cut(clocks.all.highest().unwrap_or(0) + 1);
        store.walk_through(cut.scan_end(), Stale::Drop, |key, state| {
            let mut lowered = Vec::new();
            for (tuple, verdicts) in state.seq.compute_sats(&cut, cx.obs) {
                if !verdicts.is_empty() && self.lowers {
                    lowered.push(tuple.clone());
                }
                cx.put(tuple, verdicts);
            }
            for tuple in lowered {
                cx.due.windows().lower(key, &state.seq.due_state(Some(&tuple)), cx.obs);
            }
        });
    }

    /// Off the records of `tuple`'s key, where its subscriber holds: at a
    /// settled time point that is what the timestamps will ever say.
    fn holds(&self, store: &mut KeyedStore<Valuation, Self::State>, tuple: &Valuation, tp: usize, obs: &mut ObservationSequence) -> bool {
        let Some(state) = store.get_mut(&self.rhs_key.gather(tuple)) else {
            return false;
        };
        state.seq.membership(Some(tuple), obs).holding.iter().any(|(_, stretches)| {
            stretches.iter().any(|&(start, stop)| start <= tp && stop.map_or(true, |stop| tp < stop))
        })
    }
}

impl DueVisits<NotSinceState> for NotSinceDue {
    fn register_time(&mut self, time: &TDataTime) {
        if let NotSinceDue::Windows(due) = self {
            due.register_time(time);
        }
    }

    /// A window whose end waited for this timestamp; in the membership mode
    /// the keys whose record's deadline it passes, asked again in the resolve.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, NotSinceState>, obs: &mut ObservationSequence) {
        match self {
            NotSinceDue::Windows(due) => due.dated(ts, store, obs),
            NotSinceDue::Membership(due) => {
                let later = due.deadlines.split_off(&ts);
                for (_, keys) in std::mem::replace(&mut due.deadlines, later) {
                    due.asked.extend(keys);
                }
            }
        }
    }

    /// After the resolve has answered every pending beta it can: the keys
    /// whose due window the settled set of the inputs, the time input's
    /// included, covers. A visit drains subscribers and parked betas, which
    /// moves the key's earliest pending time point, and a removed key leaves
    /// the agenda. The membership mode cleans up in the resolve.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, NotSinceState>, obs: &mut ObservationSequence)
        -> Emitted {
        if let NotSinceDue::Windows(due) = self {
            due.clean(view, store, obs);
        }
        Vec::new()
    }
}
