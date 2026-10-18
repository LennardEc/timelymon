//! The monitor's input source as one struct: both input handles, the island
//! capabilities, the source guard and the tp -> timestamp map. Every path that
//! gives the dataflow facts, timestamps or claims goes through
//! [`InputFeeder`]: the three input loops of `src/bin/main.rs` (latency
//! `-l`, stdin and file) and `verify`'s schedule runner.

use std::collections::HashMap;

use timely::dataflow::operators::vec::unordered_input::UnorderedHandle;
use timely::dataflow::operators::ActivateCapability;
use timely::worker::Worker;

use super::island_inputs::IslandInputs;
use crate::core::run::Run;
use super::source_guard::{SourceCounters, SourceGuard};
use super::trace_domain::TraceDomain;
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
    /// `--tp-eq-ts` one of the time points it adds to the trace.
    pub gave_ts: bool,
}

/// Under `--tp-eq-ts`, a claim (ELAPSED or WATERMARK) that names a time point
/// so far from the trace that it would add more than this many time points
/// stops the run ([`ClaimTooFar`]): the source gives every time point that
/// joins the trace its own timestamp message (timestamp ranges are planned).
pub const MAX_TIME_POINTS_PER_CLAIM: usize = 100_000;

/// A claim refused under `--tp-eq-ts`: it names `named`, which would add
/// `adds` time points to the trace, more than [`MAX_TIME_POINTS_PER_CLAIM`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimTooFar {
    pub named: usize,
    pub adds: usize,
    /// The lowest and the highest time point named before the claim.
    pub trace: Option<(usize, usize)>,
}

impl std::fmt::Display for ClaimTooFar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let trace = match self.trace {
            Some((lo, hi)) => format!("time points {lo}..={hi} so far"),
            None => "no time point so far".to_string(),
        };
        write!(
            f,
            "under --tp-eq-ts this claim names tp {}, which would add {} time points to the trace ({trace}); \
             the source gives each time point its own timestamp message and refuses more than {} for one \
             claim (timestamp ranges are planned)",
            self.named, self.adds, MAX_TIME_POINTS_PER_CLAIM
        )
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
    /// Under `--tp-eq-ts`, the time points of the trace: every one between
    /// the lowest and the highest named has been given its number as its
    /// timestamp, one message per time point, so the operators that read the
    /// time stream see every time point of the trace (empty time points and
    /// time points only a claim names included). A time point between a live one and the
    /// domain is live too (a claim that settled one would have named it, and a
    /// WATERMARK settles a prefix), so every one that joins gets its message.
    /// `None` without the flag.
    trace: Option<TraceDomain>,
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
            trace: tp_eq_ts.then(TraceDomain::default),
            signature,
        }
    }

    /// The guard's admission of a record at `tp` with timestamp `ts`: `None`
    /// when it is dropped, else the timestamp to use (`tp` under
    /// `--tp-eq-ts`).
    fn admit(&mut self, tp: usize, ts: Option<usize>) -> Option<Option<usize>> {
        if self.guard.admit_fact(tp) && self.guard.admit_tp_eq_ts(tp, ts) {
            Some(if self.trace.is_some() { Some(tp) } else { ts })
        } else {
            None
        }
    }

    /// The input names `tp`. Under `--tp-eq-ts`, if `tp` is live, the trace
    /// grows to it ([`TraceDomain::reach`]), and each time point that joins is
    /// given its timestamp, its own number. Returns whether a timestamp was
    /// given; without the flag none is.
    fn name(&mut self, tp: usize) -> bool {
        let Some(trace) = self.trace.as_mut() else {
            return false;
        };
        if trace.contains(tp) || self.islands.settled().contains(tp) {
            return false;
        }
        let mut gave = false;
        for t in trace.reach(tp) {
            gave |= self.give_timestamp_if_new(t, t);
        }
        gave
    }

    /// [`InputFeeder::name`] for a claim, which under `--tp-eq-ts` may add at
    /// most [`MAX_TIME_POINTS_PER_CLAIM`] time points; a claim that would add
    /// more names nothing and is refused.
    fn name_claimed(&mut self, tp: usize) -> Result<(), ClaimTooFar> {
        if let Some(trace) = self.trace {
            let adds = if self.islands.settled().contains(tp) { 0 } else { trace.would_add(tp) };
            if adds > MAX_TIME_POINTS_PER_CLAIM {
                return Err(ClaimTooFar { named: tp, adds, trace: trace.bounds() });
            }
        }
        self.name(tp);
        Ok(())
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
    /// later. Under `--tp-eq-ts` the record names its time point first.
    fn admit_and_timestamp(&mut self, tp: usize, ts: Option<usize>) -> Option<FactFed> {
        let ts = self.admit(tp, ts)?;
        let mut fed = FactFed { admitted: true, gave_ts: self.name(tp) };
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
    /// and `tp` is named.
    pub fn prefeed_timestamp(&mut self, tp: usize, ts: usize) {
        if self.timestamps.contains_key(&tp) {
            return;
        }
        let given = if self.trace.is_some() {
            self.name(tp);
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
    /// this one, or under `--tp-eq-ts` one of the time points that join the
    /// trace with it.
    pub fn timestamp(&mut self, tp: usize, ts: usize) -> bool {
        assert!(self.trace.is_none() || ts == tp, "timestamp {ts} for tp {tp} under --tp-eq-ts");
        let joined = self.name(tp);
        self.give_and_check_timestamp(tp, ts) || joined
    }

    /// `>WATERMARK wm<`: settles every tp < wm. A regressing watermark is
    /// ignored (the guard warns). Returns whether it was admitted. Under
    /// `--tp-eq-ts` it names wm - 1 first, the highest time point it settles;
    /// `Err` (nothing named, nothing settled) when that would add more than
    /// [`MAX_TIME_POINTS_PER_CLAIM`] time points to the trace.
    pub fn watermark(&mut self, wm: i64) -> Result<bool, ClaimTooFar> {
        let t = if wm < 0 { 0 } else { wm as usize };
        if let Some(top) = t.checked_sub(1).filter(|_| self.guard.admits_watermark(t)) {
            self.name_claimed(top)?;
        }
        if self.guard.admit_watermark(t) {
            self.islands.watermark(t);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// `>ELAPSED tp<`: settles `tp`. The claim gives no timestamp: one a fact
    /// line gave before stays, and without `--tp-eq-ts` a time point without
    /// one stays without (a fact line arriving later is refused, its timestamp
    /// with it). Under the flag the claim names `tp` first, so a live `tp`
    /// joins the trace and has its timestamp by the promise; `Err` (nothing
    /// named, nothing settled) when that would add more than
    /// [`MAX_TIME_POINTS_PER_CLAIM`] time points.
    pub fn elapsed(&mut self, tp: usize) -> Result<(), ClaimTooFar> {
        self.name_claimed(tp)?;
        self.islands.elapse(Run::point(tp));
        Ok(())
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
    use super::{ClaimTooFar, FactFed, InputFeeder, MAX_TIME_POINTS_PER_CLAIM};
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
            f.elapsed(2).unwrap();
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
            f.elapsed(2).unwrap();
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
    /// claim gives none either, but it names the time point it settles, which
    /// joins the trace, so it is given its number, and so is the empty time
    /// point below it.
    #[test]
    fn an_elapse_keeps_the_timestamp_a_fact_gave() {
        let got = run(false, Vec::new(), |f| {
            f.fact(2, Some(20), fact("A", &[1, 2]));
            f.elapsed(2).unwrap();
        });
        assert_eq!(got.time, vec![(TimePoint(2), vec![20])]);
        assert_eq!(got.data, vec![(TimePoint(2), vec![fact("A", &[1, 2])])]);
        assert!(got.counters.is_clean());
        let got = run(true, Vec::new(), |f| {
            f.fact(1, None, fact("A", &[1, 2]));
            f.elapsed(1).unwrap();
            f.elapsed(3).unwrap();
        });
        assert_eq!(got.time, vec![(TimePoint(1), vec![1]), (TimePoint(2), vec![2]), (TimePoint(3), vec![3])]);
        assert!(got.counters.is_clean());
    }

    /// Under `--tp-eq-ts` every live time point the input names joins the
    /// trace, and each time point that joins is given its number as its
    /// timestamp, in the order the trace grows: the empty time points between
    /// two facts, a time point only a claim settles, one below the first fact
    /// that a later fact names, and the time points up to a WATERMARK's
    /// highest. A claim of a settled time point adds none.
    #[test]
    fn tp_eq_ts_gives_every_time_point_of_the_trace_its_number() {
        let got = run(true, Vec::new(), |f| {
            assert_eq!(f.fact(4, None, fact("A", &[1, 1])), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(7, Some(7), fact("A", &[2, 2])), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(5, None, fact("A", &[3, 3])), FactFed { admitted: true, gave_ts: false });
            f.elapsed(9).unwrap();
            assert_eq!(f.fact(2, None, fact("A", &[4, 4])), FactFed { admitted: true, gave_ts: true });
            assert!(f.watermark(13).unwrap());
            f.elapsed(1).unwrap();
            assert!(!f.timestamp(8, 8), "inside the trace already");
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
    /// it starts the trace there, below the trace it grows it down to there.
    /// Nothing below the trace is given a timestamp.
    #[test]
    fn tp_eq_ts_a_watermark_names_its_highest_time_point() {
        let got = run(true, Vec::new(), |f| {
            assert!(f.watermark(5).unwrap());
            f.elapsed(2).unwrap();
            f.fact(6, None, fact("A", &[1, 1]));
        });
        assert_eq!(got.time, vec![(TimePoint(4), vec![4]), (TimePoint(5), vec![5]), (TimePoint(6), vec![6])]);
        let got = run(true, Vec::new(), |f| {
            f.fact(6, None, fact("A", &[1, 1]));
            assert!(f.watermark(4).unwrap());
        });
        assert_eq!(got.time, vec![(TimePoint(6), vec![6]), (TimePoint(3), vec![3]), (TimePoint(4), vec![4]), (TimePoint(5), vec![5])]);
    }

    /// Under `--tp-eq-ts` a claim that would add more than
    /// `MAX_TIME_POINTS_PER_CLAIM` time points is refused: it names nothing
    /// and settles nothing. One that adds exactly that many is admitted, and
    /// so is any claim of a time point that is already settled, or inside the
    /// trace; without the flag no claim names a time point.
    #[test]
    fn tp_eq_ts_refuses_a_claim_that_adds_too_many_time_points() {
        let max = MAX_TIME_POINTS_PER_CLAIM;
        let got = run(true, Vec::new(), move |f| {
            f.fact(3, None, fact("A", &[1, 1]));
            let far = 3 + max + 1;
            assert_eq!(f.elapsed(far), Err(ClaimTooFar { named: far, adds: max + 1, trace: Some((3, 3)) }));
            assert_eq!(
                f.watermark(far as i64 + 1),
                Err(ClaimTooFar { named: far, adds: max + 1, trace: Some((3, 3)) })
            );
            // nothing was settled: tp 4 still takes a fact
            assert_eq!(f.fact(4, None, fact("A", &[2, 2])), FactFed { admitted: true, gave_ts: true });
            assert!(f.watermark(2).unwrap(), "a WATERMARK below the trace adds two time points");
            assert_eq!(f.elapsed(0), Ok(()), "a settled time point names nothing");
            assert_eq!(f.elapsed(4 + max), Ok(()), "a claim adding exactly the limit is admitted");
        });
        let given: Vec<usize> = got.time.iter().map(|(t, _)| t.bounds().unwrap().0).collect();
        assert_eq!(given[..4], [3, 4, 1, 2]);
        assert_eq!(given[4..], (5..=4 + max).collect::<Vec<_>>()[..], "one timestamp message per added time point");
        assert_eq!(got.data.len(), 2);
        let message = ClaimTooFar { named: 20_000_004, adds: 20_000_000, trace: Some((0, 4)) }.to_string();
        assert!(
            message.contains("names tp 20000004")
                && message.contains("add 20000000 time points")
                && message.contains("0..=4")
                && message.contains(&max.to_string()),
            "{message}"
        );
        let got = run(false, Vec::new(), move |f| {
            assert_eq!(f.elapsed(3 * max), Ok(()));
            assert_eq!(f.watermark(4 * max as i64), Ok(true));
        });
        assert!(got.time.is_empty(), "without the flag a claim gives no timestamp");
    }

    #[test]
    fn a_fact_below_the_watermark_is_dropped() {
        let got = run(false, Vec::new(), |f| {
            assert!(f.watermark(3).unwrap());
            let fed = f.fact(2, Some(2), fact("A", &[1, 2]));
            assert_eq!(fed, FactFed::default());
            assert!(!f.watermark(1).unwrap(), "a regressing watermark is ignored");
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
