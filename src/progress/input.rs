//! The monitor's input source as one struct: both input handles, the island
//! capabilities, the source guard and the tp -> timestamp map. Every path that
//! gives the dataflow facts, timestamps or claims goes through
//! [`InputFeeder`]: the three input loops of `src/bin/main.rs` (latency
//! `-l`, stdin and file) and `verify`'s schedule runner.

use std::collections::HashMap;
use std::ops::RangeInclusive;

use timely::dataflow::operators::vec::unordered_input::UnorderedHandle;
use timely::dataflow::operators::ActivateCapability;
use timely::worker::Worker;

use super::island_inputs::IslandInputs;
use crate::core::run::Run;
use super::source_guard::{SourceCounters, SourceGuard};
use crate::parser::csv_parser::apply_signature_to_fact;
use crate::parser::formula_syntax_tree::Formula;
use crate::parser::signature_parser::PredSig;
use crate::types::TDataTime;

pub type DataHandle = UnorderedHandle<TDataTime, Formula>;
pub type TimeHandle = UnorderedHandle<TDataTime, usize>;

/// What feeding one fact or segment did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FactFed {
    /// The guard admitted the record: at or above the watermark and, under
    /// `--tp-eq-ts`, keeping the promise ts = tp.
    pub admitted: bool,
    /// The record gave a time point its first timestamp: its own, or under
    /// `--tp-eq-ts` one of the time points it adds to the identity stretch.
    pub gave_ts: bool,
}

/// Under `--tp-eq-ts`: the time points the source has given their timestamp,
/// which is their own number. They form one stretch, from the lowest to the
/// highest time point the input names while it is live: a fact names its time
/// point, an ELAPSED claim the one it settles, a WATERMARK w the highest one
/// it settles, w - 1.
///
/// The promise fixes the timestamp of every time point, also of one that only
/// a claim settles or that no line names (a gap). The source gives it to each
/// time point that joins the stretch, one message per time point, so every
/// operator reads it exactly like a timestamp a fact line gives, and the time
/// domain ends at the highest time point the input names, not at the last
/// fact. A time point between a live one and the stretch is live too (a claim
/// that settled one would have grown the stretch over it, and a WATERMARK
/// settles a prefix), so every time point of the stretch gets its timestamp.
/// The time points below the stretch keep none, as without the flag: giving
/// each its own would take one message per time point from 0 on (1.8e9 for a
/// feed numbered by the epoch second). A time point far above the stretch
/// costs one message for each time point it adds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct IdentityStretch {
    /// The lowest and the highest time point given its timestamp.
    bounds: Option<(usize, usize)>,
}

impl IdentityStretch {
    /// Nothing joins.
    const NONE: RangeInclusive<usize> = 1..=0;

    fn contains(&self, tp: usize) -> bool {
        self.bounds.is_some_and(|(lo, hi)| lo <= tp && tp <= hi)
    }

    /// The stretch grown to `tp`, from below or from above: the time points
    /// that join it, in increasing order. `usize::MAX` never joins: it is
    /// the stamp of the open element, read as live from there on, so no
    /// time point can carry a timestamp there.
    fn reach(&mut self, tp: usize) -> RangeInclusive<usize> {
        if tp == usize::MAX {
            return Self::NONE;
        }
        let (joined, bounds) = match self.bounds {
            None => (tp..=tp, (tp, tp)),
            Some((lo, hi)) if tp < lo => (tp..=lo - 1, (tp, hi)),
            Some((lo, hi)) if tp > hi => (hi + 1..=tp, (lo, tp)),
            Some(_) => return Self::NONE,
        };
        self.bounds = Some(bounds);
        joined
    }
}

/// The source of a monitor run: worker 0 holds one, every other worker holds
/// none (its handles and capabilities drop at the end of its closure).
pub struct InputFeeder {
    data: DataHandle,
    time: TimeHandle,
    islands: IslandInputs,
    guard: SourceGuard,
    /// tp -> ts for every time point whose timestamp was given (main's
    /// `tp_to_ts`; std HashMap, as there).
    timestamps: HashMap<usize, usize>,
    /// `Some` under `--tp-eq-ts`.
    identity: Option<IdentityStretch>,
    /// Applied to each fact given by [`InputFeeder::fact`]; empty = no
    /// signature (or one already applied by the caller).
    signature: Vec<PredSig>,
}

impl InputFeeder {
    pub fn new(
        data: DataHandle,
        data_cap: ActivateCapability<TDataTime>,
        time: TimeHandle,
        time_cap: ActivateCapability<TDataTime>,
        tp_eq_ts: bool,
        signature: Vec<PredSig>,
    ) -> Self {
        InputFeeder {
            data,
            time,
            islands: IslandInputs::new(data_cap, time_cap),
            guard: SourceGuard::new(tp_eq_ts),
            timestamps: HashMap::with_capacity(8),
            identity: tp_eq_ts.then(IdentityStretch::default),
            signature,
        }
    }

    /// The guard's admission of a record at `tp` with timestamp `ts`: `None`
    /// when it is dropped, else the timestamp to use (`tp` under
    /// `--tp-eq-ts`).
    fn admit(&mut self, tp: usize, ts: Option<usize>) -> Option<Option<usize>> {
        if self.guard.admit_fact(tp) && self.guard.admit_tp_eq_ts(tp, ts) {
            Some(if self.identity.is_some() { Some(tp) } else { ts })
        } else {
            None
        }
    }

    /// The input names `tp`. Under `--tp-eq-ts`, if `tp` is live, it joins
    /// the [`IdentityStretch`], and each time point that joins with it is given
    /// its timestamp, its own number. Returns whether a timestamp was given;
    /// without the flag none is.
    fn join_identity(&mut self, tp: usize) -> bool {
        let Some(stretch) = self.identity.as_mut() else {
            return false;
        };
        if stretch.contains(tp) || self.islands.settled().contains(tp) {
            return false;
        }
        let mut gave = false;
        for t in stretch.reach(tp) {
            gave |= self.give_timestamp_if_new(t, t);
        }
        gave
    }

    /// Give `tp` its timestamp unless one was given already or `tp` lies in
    /// no held island (it elapsed). Returns whether it was given.
    fn give_timestamp_if_new(&mut self, tp: usize, ts: usize) -> bool {
        if self.timestamps.contains_key(&tp) {
            return false;
        }
        match self.islands.mint_time(tp) {
            Some(tc) => {
                self.time.activate().session(&tc).give(ts);
                self.timestamps.insert(tp, ts);
                true
            }
            None => false,
        }
    }

    /// A timestamp a line carries for `tp`: given to `tp` if it is the first
    /// and `tp` has not elapsed, and checked by the guard's ts-monotonicity
    /// check (see `SourceGuard`) whenever `tp` has a timestamp afterwards. A
    /// time point that elapsed without one keeps none, so the guard does not
    /// record this timestamp either: later timestamps are not measured
    /// against one the dataflow never received. The check is idempotent per
    /// tp, so it also covers timestamps a warm-up pre-fed. Returns whether
    /// the timestamp was given.
    fn give_and_check_timestamp(&mut self, tp: usize, ts: usize) -> bool {
        let given = self.give_timestamp_if_new(tp, ts);
        if self.timestamps.contains_key(&tp) {
            self.guard.check_ts(tp, ts);
        }
        given
    }

    /// The admission and timestamp steps a fact and a segment share: the
    /// timestamp belongs to the tp and is given even if the record is dropped
    /// later. Under `--tp-eq-ts` the record's time point joins the identity
    /// stretch first.
    fn admit_and_timestamp(&mut self, tp: usize, ts: Option<usize>) -> Option<FactFed> {
        let ts = self.admit(tp, ts)?;
        let mut fed = FactFed { admitted: true, gave_ts: self.join_identity(tp) };
        if let Some(ts) = ts {
            fed.gave_ts |= self.give_and_check_timestamp(tp, ts);
        }
        Some(fed)
    }

    /// The file-mode timestamp warm-up and verify's `first` placement: give
    /// `tp` its timestamp before any fact. The guard is not consulted (no
    /// `check_ts`), as in the warm-up. The time point must not have elapsed.
    /// Under `--tp-eq-ts` the timestamp is `tp` itself, whatever `ts` says
    /// (a sampled record that breaks the promise is dropped when it is fed),
    /// and `tp` joins the identity stretch.
    pub fn prefeed_timestamp(&mut self, tp: usize, ts: usize) {
        if self.timestamps.contains_key(&tp) {
            return;
        }
        let given = if self.identity.is_some() {
            self.join_identity(tp);
            self.timestamps.contains_key(&tp)
        } else {
            self.give_timestamp_if_new(tp, ts)
        };
        assert!(given, "prefeed_timestamp: tp {tp} lies in no held island (pre-fed after a claim?)");
    }

    /// One fact line (stdin, latency): admission, the timestamp, the
    /// signature (an incompatible record is warned about and dropped) and the
    /// fact, which a time point that already elapsed refuses.
    pub fn fact(&mut self, tp: usize, ts: Option<usize>, mut fact: Formula) -> FactFed {
        let Some(fed) = self.admit_and_timestamp(tp, ts) else {
            return FactFed::default();
        };
        match apply_signature_to_fact(&mut fact, &self.signature, tp) {
            Ok(()) => match self.islands.mint_data(tp) {
                Some(dc) => self.data.activate().session(&dc).give(fact),
                None => self.guard.reject_elapsed(tp),
            },
            Err(reason) => self.guard.warn_malformed(&reason),
        }
        fed
    }

    /// One segment of facts of one time point (file mode, verify): the same
    /// admission and timestamp steps as [`InputFeeder::fact`], no signature
    /// (the caller applied it), one session for all facts.
    pub fn segment(&mut self, tp: usize, ts: Option<usize>, facts: Vec<Formula>) -> FactFed {
        assert!(!facts.is_empty(), "segment at tp {tp} without facts");
        let Some(fed) = self.admit_and_timestamp(tp, ts) else {
            return FactFed::default();
        };
        match self.islands.mint_data(tp) {
            Some(dc) => self.data.activate().session(&dc).give_iterator(facts.into_iter()),
            None => self.guard.reject_elapsed(tp),
        }
        fed
    }

    /// A timestamp on its own (verify). Returns whether a timestamp was given:
    /// this one, or under `--tp-eq-ts` one of the identity stretch's.
    pub fn timestamp(&mut self, tp: usize, ts: usize) -> bool {
        assert!(self.identity.is_none() || ts == tp, "timestamp {ts} for tp {tp} under --tp-eq-ts");
        let joined = self.join_identity(tp);
        self.give_and_check_timestamp(tp, ts) || joined
    }

    /// `>WATERMARK wm<`: settles every tp < wm. A regressing watermark is
    /// ignored (the guard warns). Returns whether it was admitted. Under
    /// `--tp-eq-ts` it names wm - 1 first, the highest time point it settles.
    pub fn watermark(&mut self, wm: i64) -> bool {
        let t = if wm < 0 { 0 } else { wm as usize };
        if self.guard.admit_watermark(t) {
            if let Some(top) = t.checked_sub(1) {
                self.join_identity(top);
            }
            self.islands.watermark(t);
            true
        } else {
            false
        }
    }

    /// `>ELAPSED tp<`: settles `tp`. The claim gives no timestamp: one a fact
    /// line gave before stays, and without `--tp-eq-ts` a time point without
    /// one stays without (a fact line arriving later is refused, its timestamp
    /// with it). Under the flag the claim names `tp` first, so a live `tp`
    /// joins the identity stretch and has its timestamp by the promise.
    pub fn elapsed(&mut self, tp: usize) {
        self.join_identity(tp);
        self.islands.elapse(Run::point(tp));
    }

    pub fn counters(&self) -> SourceCounters {
        self.guard.counters()
    }

    /// The end of the input: the guard's summary on stderr, then the tp -> ts
    /// map and the counters. The handles and capabilities drop here.
    pub fn finish(self) -> (HashMap<usize, usize>, SourceCounters) {
        self.guard.report();
        let counters = self.guard.counters();
        (self.timestamps, counters)
    }
}

/// The bounded release drain after a claim: step until the dataflow is quiet
/// (two idle steps in a row), at most 64 steps. One step is one hop, and a
/// momentarily idle scheduler can still have a progress update in flight, so
/// brief idles are tolerated instead of breaking on the first. Bounded: a
/// cyclic (LETPAST) or self-activating dataflow cannot spin here.
pub fn release_drain(worker: &mut Worker) {
    let mut idle = 0;
    for _ in 0..64 {
        if worker.step() {
            idle = 0;
        } else {
            idle += 1;
            if idle >= 2 {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FactFed, IdentityStretch, InputFeeder};
    use crate::parser::formula_syntax_tree::{Arg, Constant, Formula};
    use crate::parser::signature_parser::{PredSig, SigType};
    use crate::types::TDataTime;
    use crate::types::TDataTime::TimePoint;
    use timely::dataflow::operators::capture::{Capture, Event};
    use timely::dataflow::operators::vec::UnorderedInput;

    fn fact(name: &str, args: &[i64]) -> Formula {
        Formula::Fact(name.to_string(), args.iter().map(|a| Arg::Cst(Constant::Int(*a))).collect())
    }

    /// Both inputs captured directly; `drive` feeds worker 0's feeder and
    /// returns its counters. Messages are (stamp, payload).
    struct Captured {
        time: Vec<(TDataTime, Vec<usize>)>,
        data: Vec<(TDataTime, Vec<Formula>)>,
        counters: super::SourceCounters,
    }

    fn run(
        tp_eq_ts: bool,
        signature: Vec<PredSig>,
        drive: impl Fn(&mut InputFeeder) + Send + Sync + 'static,
    ) -> Captured {
        let (time_send, time_recv) = std::sync::mpsc::channel();
        let (data_send, data_recv) = std::sync::mpsc::channel();
        let time_send = std::sync::Arc::new(std::sync::Mutex::new(time_send));
        let data_send = std::sync::Arc::new(std::sync::Mutex::new(data_send));
        let counters = timely::execute(timely::Config::thread(), move |worker| {
            let time_send = time_send.lock().unwrap().clone();
            let data_send = data_send.lock().unwrap().clone();
            let (data, data_cap, time, time_cap) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let ((time, time_cap), time_stream) = scope.new_unordered_input::<usize>();
                let ((data, data_cap), data_stream) = scope.new_unordered_input::<Formula>();
                time_stream.capture_into(time_send);
                data_stream.capture_into(data_send);
                (data, data_cap, time, time_cap)
            });
            let mut feeder = InputFeeder::new(data, data_cap, time, time_cap, tp_eq_ts, signature.clone());
            drive(&mut feeder);
            feeder.finish().1
        })
        .unwrap()
        .join()
        .pop()
        .unwrap()
        .unwrap();
        fn messages<D>(events: Vec<Event<TDataTime, Vec<D>>>) -> Vec<(TDataTime, Vec<D>)> {
            events
                .into_iter()
                .filter_map(|e| match e {
                    Event::Messages(t, d) => Some((t, d)),
                    Event::Progress(_) => None,
                })
                .collect()
        }
        Captured {
            time: messages(time_recv.iter().collect()),
            data: messages(data_recv.iter().collect()),
            counters,
        }
    }

    #[test]
    fn a_fact_with_ts_gives_its_timestamp_then_its_payload() {
        let got = run(false, Vec::new(), |f| {
            let fed = f.fact(3, Some(30), fact("A", &[1, 2]));
            assert_eq!(fed, FactFed { admitted: true, gave_ts: true });
            let again = f.fact(3, Some(30), fact("A", &[3, 4]));
            assert_eq!(again, FactFed { admitted: true, gave_ts: false });
        });
        assert_eq!(got.time, vec![(TimePoint(3), vec![30])]);
        assert_eq!(
            got.data.iter().flat_map(|(t, d)| d.iter().map(move |x| (t.clone(), x.clone()))).collect::<Vec<_>>(),
            vec![(TimePoint(3), fact("A", &[1, 2])), (TimePoint(3), fact("A", &[3, 4]))]
        );
        assert!(got.counters.is_clean());
    }

    #[test]
    fn an_elapse_gives_no_timestamp_and_drops_a_later_fact() {
        let got = run(false, Vec::new(), |f| {
            f.elapsed(2);
            let fed = f.fact(2, Some(20), fact("A", &[1, 2]));
            assert_eq!(fed, FactFed { admitted: true, gave_ts: false });
        });
        assert!(got.time.is_empty(), "the settled time point stays without a timestamp");
        assert!(got.data.is_empty());
        assert_eq!(got.counters.dropped_facts, 1);
    }

    /// A fact dropped because its time point elapsed without a timestamp
    /// leaves no timestamp in the guard either: a later time point with a
    /// smaller timestamp than the dropped one is no ts-monotonicity
    /// violation, since the dataflow never received the dropped one.
    #[test]
    fn a_dropped_late_fact_leaves_no_timestamp_in_the_guard() {
        let got = run(false, Vec::new(), |f| {
            f.fact(1, Some(10), fact("A", &[1, 2]));
            f.elapsed(2);
            let late = f.fact(2, Some(50), fact("A", &[3, 4]));
            assert_eq!(late, FactFed { admitted: true, gave_ts: false });
            let next = f.fact(3, Some(30), fact("A", &[5, 6]));
            assert_eq!(next, FactFed { admitted: true, gave_ts: true });
        });
        assert_eq!(got.time, vec![(TimePoint(1), vec![10]), (TimePoint(3), vec![30])]);
        assert_eq!(got.counters.dropped_facts, 1);
        assert_eq!(got.counters.ts_violations, 0, "the dropped fact's timestamp was recorded");
    }

    /// Without `--tp-eq-ts` the timestamp of a time point comes from its fact
    /// lines only: an elapse keeps the one a fact gave. Under the flag the
    /// claim gives none either, but the time point it settles joins the
    /// identity stretch, so it is given its number, and so is the gap below it.
    #[test]
    fn an_elapse_keeps_the_timestamp_a_fact_gave() {
        let got = run(false, Vec::new(), |f| {
            f.fact(2, Some(20), fact("A", &[1, 2]));
            f.elapsed(2);
        });
        assert_eq!(got.time, vec![(TimePoint(2), vec![20])]);
        assert_eq!(got.data, vec![(TimePoint(2), vec![fact("A", &[1, 2])])]);
        assert!(got.counters.is_clean());
        let got = run(true, Vec::new(), |f| {
            f.fact(1, None, fact("A", &[1, 2]));
            f.elapsed(1);
            f.elapsed(3);
        });
        assert_eq!(got.time, vec![(TimePoint(1), vec![1]), (TimePoint(2), vec![2]), (TimePoint(3), vec![3])]);
        assert!(got.counters.is_clean());
    }

    #[test]
    fn the_identity_stretch_grows_from_below_and_from_above() {
        let mut s = IdentityStretch::default();
        assert_eq!(s.reach(5), 5..=5);
        assert_eq!(s.reach(5), IdentityStretch::NONE);
        assert_eq!(s.reach(8), 6..=8);
        assert_eq!(s.reach(3), 3..=4);
        assert_eq!(s.reach(7), IdentityStretch::NONE);
        assert_eq!(s.reach(10), 9..=10);
        assert_eq!(s.reach(usize::MAX), IdentityStretch::NONE);
        assert_eq!(s.bounds, Some((3, 10)));
        assert!(s.contains(3) && s.contains(10) && !s.contains(2) && !s.contains(11));
        assert_eq!(IdentityStretch::NONE.count(), 0);
    }

    /// Under `--tp-eq-ts` every live time point the input names joins the
    /// stretch, and each time point that joins is given its number as its
    /// timestamp, in the order the stretch grows: the gap between two facts,
    /// a time point only a claim settles, one below the first fact that a
    /// later fact names, and the time points up to a WATERMARK's highest. A
    /// claim of a settled time point adds none.
    #[test]
    fn tp_eq_ts_gives_every_time_point_of_the_stretch_its_number() {
        let got = run(true, Vec::new(), |f| {
            assert_eq!(f.fact(4, None, fact("A", &[1, 1])), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(7, Some(7), fact("A", &[2, 2])), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(5, None, fact("A", &[3, 3])), FactFed { admitted: true, gave_ts: false });
            f.elapsed(9);
            assert_eq!(f.fact(2, None, fact("A", &[4, 4])), FactFed { admitted: true, gave_ts: true });
            assert!(f.watermark(13));
            f.elapsed(1);
            assert!(!f.timestamp(8, 8), "inside the stretch already");
        });
        let given: Vec<usize> = got
            .time
            .iter()
            .map(|(t, ts)| {
                assert_eq!(ts, &vec![t.bounds().unwrap().0], "{t:?}");
                t.bounds().unwrap().0
            })
            .collect();
        assert_eq!(given, vec![4, 5, 6, 7, 8, 9, 2, 3, 10, 11, 12]);
        assert!(got.counters.is_clean(), "{:?}", got.counters);
    }

    /// A WATERMARK names the highest time point it settles: before any fact
    /// it starts the stretch there, below the stretch it grows it down to
    /// there. Nothing below the stretch is given a timestamp.
    #[test]
    fn tp_eq_ts_a_watermark_names_its_highest_time_point() {
        let got = run(true, Vec::new(), |f| {
            assert!(f.watermark(5));
            f.elapsed(2);
            f.fact(6, None, fact("A", &[1, 1]));
        });
        assert_eq!(got.time, vec![(TimePoint(4), vec![4]), (TimePoint(5), vec![5]), (TimePoint(6), vec![6])]);
        let got = run(true, Vec::new(), |f| {
            f.fact(6, None, fact("A", &[1, 1]));
            assert!(f.watermark(4));
        });
        assert_eq!(got.time, vec![(TimePoint(6), vec![6]), (TimePoint(3), vec![3]), (TimePoint(4), vec![4]), (TimePoint(5), vec![5])]);
    }

    #[test]
    fn a_fact_below_the_watermark_is_dropped() {
        let got = run(false, Vec::new(), |f| {
            assert!(f.watermark(3));
            let fed = f.fact(2, Some(2), fact("A", &[1, 2]));
            assert_eq!(fed, FactFed::default());
            assert!(!f.watermark(1), "a regressing watermark is ignored");
        });
        assert!(got.time.is_empty() && got.data.is_empty());
        assert_eq!((got.counters.dropped_facts, got.counters.ignored_watermarks), (1, 1));
    }

    #[test]
    fn a_malformed_fact_is_dropped_but_its_timestamp_is_given() {
        let sig = vec![("A".to_string(), vec![SigType::INT, SigType::INT])];
        let got = run(false, sig, |f| {
            let fed = f.fact(4, Some(40), fact("A", &[1]));
            assert_eq!(fed, FactFed { admitted: true, gave_ts: true });
        });
        assert_eq!(got.time, vec![(TimePoint(4), vec![40])]);
        assert!(got.data.is_empty());
        assert_eq!(got.counters.malformed_facts, 1);
    }

    #[test]
    fn prefeed_does_not_check_timestamps() {
        // Pre-fed out of tp/ts order: check_ts would flag 5 -> 1 against 4 -> 9.
        let got = run(false, Vec::new(), |f| {
            f.prefeed_timestamp(4, 9);
            f.prefeed_timestamp(5, 1);
            f.prefeed_timestamp(4, 9);
            assert_eq!(f.counters().ts_violations, 0);
            // a later timestamp of its own is checked against nothing pre-fed
            assert!(!f.timestamp(4, 9), "already given");
        });
        assert_eq!(got.time, vec![(TimePoint(4), vec![9]), (TimePoint(5), vec![1])]);
        assert!(got.counters.is_clean());
    }

    #[test]
    fn segments_feed_in_one_session_and_tp_eq_ts_stamps_the_tp() {
        let got = run(true, Vec::new(), |f| {
            let fed = f.segment(7, None, vec![fact("B", &[1, 1]), fact("B", &[2, 2])]);
            assert_eq!(fed, FactFed { admitted: true, gave_ts: true });
            let broken = f.segment(8, Some(9), vec![fact("B", &[3, 3])]);
            assert_eq!(broken, FactFed::default());
        });
        assert_eq!(got.time, vec![(TimePoint(7), vec![7])]);
        assert_eq!(got.data, vec![(TimePoint(7), vec![fact("B", &[1, 1]), fact("B", &[2, 2])])]);
        assert_eq!(got.counters.tp_ts_mismatches, 1);
    }
}
