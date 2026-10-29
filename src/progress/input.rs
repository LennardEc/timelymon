//! The monitor's input source as one struct: both input handles, the
//! capabilities of the live stretches, the source guard and the timestamps it
//! gave the time points still open. Every path that gives the dataflow facts, timestamps or claims goes
//! through [`InputFeeder`]: the three input loops of `src/bin/main.rs`
//! (latency `-l`, stdin and file) and `verify`'s schedule runner. A fact line
//! and a timestamp line (`tp=x, ts=y`, no fact) go through the same admission
//! and timestamp steps.

use std::collections::{BTreeMap, HashMap};
use std::ops::RangeInclusive;
use std::sync::{Arc, OnceLock};

use timely::dataflow::operators::vec::unordered_input::UnorderedHandle;
use timely::dataflow::operators::ActivateCapability;
use timely::worker::Worker;

use super::island_inputs::IslandInputs;
use crate::core::run::Run;
use super::source_guard::{LineKind, SourceCounters, SourceGuard};
use super::time_message::TimeMessage;
use super::trace_domain::TraceDomain;
use crate::parser::csv_parser::{apply_signature_to_fact, timestamp_given, Segment};
use crate::parser::formula_syntax_tree::Formula;
use crate::parser::signature_parser::PredSig;
use crate::types::TDataTime;

pub type DataHandle = UnorderedHandle<TDataTime, Formula>;
pub type TimeHandle = UnorderedHandle<TDataTime, usize>;

/// What feeding one fact, segment or timestamp line did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FactFed {
    /// The guard admitted the line: at or above the watermark and, under
    /// `--tp-eq-ts`, keeping the promise ts = tp.
    pub admitted: bool,
    /// The record gave a time point its first timestamp: its own, or under
    /// `--tp-eq-ts` one of the time points it adds to the trace.
    pub gave_ts: bool,
}

/// The highest time point the input named, which the source hands to the
/// output sinks of its run when the input ends. The trace runs up to it, so
/// a sink caps the settled time points it announces there once the frontier
/// leaves no tail. One per run: every worker's sink shares it, and a run's
/// input ends once.
#[derive(Clone, Debug, Default)]
pub struct HighestNamed(Arc<OnceLock<usize>>);

impl HighestNamed {
    /// The input has ended, and `tp` is the highest time point it named. A
    /// second end of the same run's input changes nothing.
    fn hand(&self, tp: usize) {
        let _ = self.0.set(tp);
    }

    /// The highest time point the input named, once the input has ended;
    /// `None` before, and after an input that named none.
    pub fn get(&self) -> Option<usize> {
        self.0.get().copied()
    }
}

/// The source of a monitor run: worker 0 holds one, every other worker holds
/// none (its handles and capabilities drop at the end of its closure).
pub struct InputFeeder {
    data: DataHandle,
    time: TimeHandle,
    islands: IslandInputs,
    guard: SourceGuard,
    /// Without `--tp-eq-ts`: tp -> ts for every time point at or above the
    /// watermark whose timestamp was given, so that a time point keeps its
    /// first. The guard drops a line below the watermark, so a watermark
    /// drops the timestamps below it too.
    timestamps: BTreeMap<usize, usize>,
    /// Under `--tp-eq-ts`, the time points of the trace. The time points that
    /// join it together (a fact, a timestamp line, an ELAPSED claim or a
    /// WATERMARK names one outside it, and every one between it and the trace
    /// joins with it) go
    /// out as one time message, stamped with their range and carrying the
    /// first one's number; the others' timestamps follow by the identity. So
    /// the operators that read the time stream learn every time point of the
    /// trace, empty ones and ones only a claim names included, with one
    /// message per range, whatever its length. `None` without the flag.
    trace: Option<TraceDomain>,
    /// Without `--tp-eq-ts`: the highest time point the input named so far.
    /// The trace runs from time point 0 to it, so the end of the input
    /// settles every time point up to it that is still live.
    highest_named: Option<usize>,
    /// Applied to each fact given by [`InputFeeder::fact`]; empty = no
    /// signature (or one already applied by the caller).
    signature: Vec<PredSig>,
    /// Where the end of the input hands the highest time point named: the
    /// run's output sinks.
    sinks: HighestNamed,
}

impl InputFeeder {
    pub fn new(
        data: DataHandle,
        data_cap: ActivateCapability<TDataTime>,
        time: TimeHandle,
        time_cap: ActivateCapability<TDataTime>,
        tp_eq_ts: bool,
        signature: Vec<PredSig>,
        sinks: HighestNamed,
    ) -> Self {
        InputFeeder {
            data,
            time,
            islands: IslandInputs::new(data_cap, time_cap),
            guard: SourceGuard::new(tp_eq_ts),
            timestamps: BTreeMap::new(),
            trace: tp_eq_ts.then(TraceDomain::default),
            highest_named: None,
            signature,
            sinks,
        }
    }

    /// The highest time point the input named so far: under `--tp-eq-ts` the
    /// top of the trace, else the highest time point a line or a claim named.
    fn highest_named(&self) -> Option<usize> {
        match &self.trace {
            Some(trace) => trace.highest(),
            None => self.highest_named,
        }
    }

    /// The guard's admission of a line of `kind` at `tp` with timestamp `ts`:
    /// `None` when it is dropped, else the timestamp to use (`tp` under
    /// `--tp-eq-ts`).
    fn admit(&mut self, kind: LineKind, tp: usize, ts: Option<usize>) -> Option<Option<usize>> {
        if self.guard.admit_line(kind, tp) && self.guard.admit_tp_eq_ts(kind, tp, ts) {
            Some(if self.trace.is_some() { Some(tp) } else { ts })
        } else {
            None
        }
    }

    /// The input names `tp`. Without `--tp-eq-ts` the trace runs from 0 to
    /// the highest time point named, which `tp` can raise. Under the flag, if
    /// `tp` is live, the trace grows to it ([`TraceDomain::reach`]), and the
    /// time points that join go out as one time message. Returns whether a
    /// time point joined; without the flag none does.
    fn name(&mut self, tp: usize) -> bool {
        let Some(trace) = self.trace.as_mut() else {
            self.highest_named = self.highest_named.max(Some(tp));
            return false;
        };
        if trace.contains(tp) || self.islands.settled().contains(tp) {
            return false;
        }
        let joined = trace.reach(tp);
        !joined.is_empty() && self.give_range(joined)
    }

    /// The time message of the time points `joined`, which join the trace
    /// together. They are live in full: a claim names the time point it
    /// settles before it settles it (a WATERMARK the highest one), so outside
    /// the trace only a prefix below it can be settled, and a range next to
    /// the trace lies above that prefix. A contiguous live range lies in one
    /// live stretch, whose capability covers its stamp.
    fn give_range(&mut self, joined: RangeInclusive<usize>) -> bool {
        let m = TimeMessage::identity(*joined.start(), *joined.end());
        let cap = self.islands.mint_time_stamp(&m.stamp());
        debug_assert!(cap.is_some(), "time points {joined:?} join the trace but lie in no live stretch");
        match cap {
            Some(cap) => {
                self.time.activate().session(&cap).give(m.ts);
                true
            }
            None => false,
        }
    }

    /// Give `tp` its timestamp unless one was given already (a time point
    /// keeps its first, [`timestamp_given`]) or `tp` lies in no held live
    /// stretch (it elapsed). Returns whether it was given. Without
    /// `--tp-eq-ts` only.
    fn give_timestamp_if_new(&mut self, tp: usize, ts: usize) -> bool {
        let Some(ts) = timestamp_given(self.timestamps.get(&tp).copied(), Some(ts)) else {
            return false;
        };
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
    /// timestamp for a time point that has elapsed comes late, outside the
    /// timestamp contract: it is not given, so the guard does not record it
    /// either, and later timestamps are not measured against one the dataflow
    /// never received. The check is idempotent per tp, so it also covers
    /// timestamps a warm-up pre-fed. Returns whether the timestamp was given.
    fn give_and_check_timestamp(&mut self, tp: usize, ts: usize) -> bool {
        let given = self.give_timestamp_if_new(tp, ts);
        if self.timestamps.contains_key(&tp) {
            self.guard.check_ts(tp, ts);
        }
        given
    }

    /// The admission and timestamp steps a fact, a segment and a timestamp
    /// line share: the timestamp belongs to the tp and is given even if the
    /// record is dropped later. Under `--tp-eq-ts` the line names its time
    /// point instead: admitting it already checked that its timestamp, if it
    /// has one, is its number, which is monotone.
    fn admit_and_timestamp(&mut self, kind: LineKind, tp: usize, ts: Option<usize>) -> Option<FactFed> {
        let ts = self.admit(kind, tp, ts)?;
        let joined = self.name(tp);
        if self.trace.is_some() {
            return Some(FactFed { admitted: true, gave_ts: joined });
        }
        let gave_ts = ts.is_some_and(|ts| self.give_and_check_timestamp(tp, ts));
        Some(FactFed { admitted: true, gave_ts })
    }

    /// The file-mode timestamp warm-up and verify's `first` placement: give
    /// `tp` its timestamp before any fact. The guard is not consulted (no
    /// `check_ts`), so the caller gives only a timestamp that the feed gives
    /// `tp` later ([`warm_up_timestamps`]). The time point must not have
    /// elapsed. Under `--tp-eq-ts` the timestamp is `tp` itself, whatever
    /// `ts` says, and `tp` is named.
    pub fn prefeed_timestamp(&mut self, tp: usize, ts: usize) {
        let given = match self.trace {
            Some(_) => {
                self.name(tp);
                self.trace.is_some_and(|trace| trace.contains(tp))
            }
            None => self.timestamps.contains_key(&tp) || self.give_timestamp_if_new(tp, ts),
        };
        assert!(given, "prefeed_timestamp: tp {tp} lies in no live stretch (pre-fed after a claim?)");
    }

    /// One fact line (stdin, latency): admission, the timestamp, the
    /// signature (an incompatible record is warned about and dropped) and the
    /// fact, which a time point that already elapsed refuses.
    pub fn fact(&mut self, tp: usize, ts: Option<usize>, mut fact: Formula) -> FactFed {
        let Some(fed) = self.admit_and_timestamp(LineKind::Fact, tp, ts) else {
            return FactFed::default();
        };
        match apply_signature_to_fact(&mut fact, &self.signature, tp) {
            Ok(()) => match self.islands.mint_data(tp) {
                Some(dc) => self.data.activate().session(&dc).give(fact),
                None => self.guard.reject_elapsed(LineKind::Fact, tp),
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
        let Some(fed) = self.admit_and_timestamp(LineKind::Fact, tp, ts) else {
            return FactFed::default();
        };
        match self.islands.mint_data(tp) {
            Some(dc) => self.data.activate().session(&dc).give_iterator(facts.into_iter()),
            None => self.guard.reject_elapsed(LineKind::Fact, tp),
        }
        fed
    }

    /// One timestamp line `tp=x, ts=y` (stdin, latency, file): the admission
    /// and timestamp steps of a fact line at `tp` with `ts=y`, and no fact. A
    /// line at a time point a claim already settled is late, as a fact there
    /// is: the guard warns and counts it, and its timestamp is not given.
    pub fn timestamp_line(&mut self, tp: usize, ts: usize) -> FactFed {
        let Some(fed) = self.admit_and_timestamp(LineKind::Timestamp, tp, Some(ts)) else {
            return FactFed::default();
        };
        if self.islands.settled().contains(tp) {
            self.guard.reject_elapsed(LineKind::Timestamp, tp);
        }
        fed
    }

    /// A timestamp on its own, as verify's schedules place it, which never
    /// place one late: unlike a timestamp line it skips the guard's admission.
    /// Returns whether a timestamp was given: this one, or under `--tp-eq-ts`
    /// one of the time points that join the trace with it.
    pub fn timestamp(&mut self, tp: usize, ts: usize) -> bool {
        let joined = self.name(tp);
        if self.trace.is_some() {
            assert_eq!(ts, tp, "timestamp {ts} for tp {tp} under --tp-eq-ts");
            return joined;
        }
        self.give_and_check_timestamp(tp, ts)
    }

    /// `>WATERMARK wm<`: settles every tp < wm. A regressing watermark is
    /// ignored (the guard warns). Returns whether it was admitted. It names
    /// wm - 1 first, the highest time point it settles.
    pub fn watermark(&mut self, wm: i64) -> bool {
        let t = if wm < 0 { 0 } else { wm as usize };
        let top = t.checked_sub(1).filter(|_| self.guard.admits_watermark(t));
        if let Some(top) = top {
            self.name(top);
        }
        if self.guard.admit_watermark(t) {
            if let Some(top) = top {
                self.settles(Run::new(0, top));
            }
            self.islands.watermark(t);
            self.timestamps = self.timestamps.split_off(&t);
            true
        } else {
            false
        }
    }

    /// `>ELAPSED tp<`: settles `tp`. The claim gives no timestamp: under the
    /// timestamp contract `tp` has the one a line gave before. A line at `tp`
    /// that arrives after the claim is late and dropped, its timestamp with
    /// it, and the guard counts a `tp` that had none. Under `--tp-eq-ts` the
    /// claim names `tp` first, so a live `tp` joins the trace and has its
    /// timestamp by the promise.
    pub fn elapsed(&mut self, tp: usize) {
        self.name(tp);
        self.settles(Run::point(tp));
        self.islands.elapse(Run::point(tp));
    }

    /// A WATERMARK, an ELAPSED claim or the end of the input settles `run`.
    /// The timestamp contract gives every time point of the trace its
    /// timestamp before that; the guard counts the live time points of `run`
    /// that have none. Under `--tp-eq-ts` every time point has its timestamp
    /// by the promise, so none counts. `usize::MAX` is no time point of the
    /// trace ([`TraceDomain::reach`]).
    fn settles(&mut self, run: Run) {
        if self.trace.is_some() {
            return;
        }
        let without = self
            .islands
            .settled()
            .gaps_in(run.lo, run.hi.saturating_add(1))
            .map(|gap| gap.hi - gap.lo + 1 - self.timestamps.range(gap.lo..=gap.hi).count())
            .sum();
        self.guard.settled_without_timestamp(without);
    }

    pub fn counters(&self) -> SourceCounters {
        self.guard.counters()
    }

    /// The end of the input: it settles every live time point of the trace,
    /// from 0 to the highest one named, and hands that time point to the
    /// output sinks before the capabilities drop, so a sink that sees the
    /// frontier leave no tail knows where the trace ends. Then the guard's
    /// summary on stderr, and the counters. The handles and capabilities drop
    /// here.
    pub fn finish(mut self) -> SourceCounters {
        if let Some(top) = self.highest_named {
            self.settles(Run::new(0, top));
        }
        if let Some(top) = self.highest_named() {
            self.sinks.hand(top);
        }
        self.guard.report();
        self.guard.counters()
    }
}

/// The timestamps the file-mode warm-up samples from: those the feed of
/// `segments` gives, by its own admission rules, in file order. A line below
/// the WATERMARK in force is dropped and gives none (a regressing WATERMARK
/// is ignored), and so is a line whose timestamp is not its time point under
/// `--tp-eq-ts`; a segment without facts is not fed. A time point gets the
/// first timestamp of the lines admitted and no other ([`timestamp_given`]).
/// So a pre-fed timestamp is one the feed gives its time point later.
pub fn warm_up_timestamps(segments: &[Segment], tp_eq_ts: bool) -> Vec<(usize, usize)> {
    let mut watermark = 0usize;
    let mut given: HashMap<usize, usize> = HashMap::new();
    let mut timestamps = Vec::new();
    for segment in segments {
        let (tp, ts) = match *segment {
            Segment::Epoch(wm) => {
                watermark = watermark.max(if wm < 0 { 0 } else { wm as usize });
                continue;
            }
            Segment::Seg(tp, Some(ts), ref facts) if !facts.is_empty() => (tp, ts),
            Segment::Seg(..) => continue,
            Segment::Timestamp(tp, ts) => (tp, ts),
        };
        if tp < watermark || (tp_eq_ts && ts != tp) {
            continue;
        }
        if let Some(ts) = timestamp_given(given.get(&tp).copied(), Some(ts)) {
            given.insert(tp, ts);
            timestamps.push((tp, ts));
        }
    }
    timestamps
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
    use super::{warm_up_timestamps, FactFed, HighestNamed, InputFeeder, SourceCounters};
    use crate::parser::csv_parser::Segment;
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
        /// What the end of the input handed to the output sinks.
        highest_named: Option<usize>,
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
        let sinks = HighestNamed::default();
        let handed = sinks.clone();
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
            let mut feeder = InputFeeder::new(data, data_cap, time, time_cap, tp_eq_ts, signature.clone(), sinks.clone());
            drive(&mut feeder);
            feeder.finish()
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
            highest_named: handed.get(),
        }
    }

    /// The end of the input hands the output sinks the highest time point
    /// the input named, and nothing before it ends: without the flag the
    /// highest a line or a claim names (a WATERMARK the highest it settles),
    /// under `--tp-eq-ts` the top of the trace. An input that names none
    /// hands none.
    #[test]
    fn the_end_of_the_input_hands_the_highest_time_point_named_to_the_sinks() {
        let got = run(false, Vec::new(), |f| {
            f.fact(4, Some(4), fact("A", &[1, 1]));
            assert!(f.watermark(9));
            assert_eq!(f.sinks.get(), None, "handed before the end of the input");
        });
        assert_eq!(got.highest_named, Some(8));
        let got = run(false, Vec::new(), |f| {
            f.timestamp_line(3, 3);
            f.elapsed(12);
            f.fact(5, Some(5), fact("A", &[1, 1]));
        });
        assert_eq!(got.highest_named, Some(12));
        let got = run(true, Vec::new(), |f| {
            f.fact(4, None, fact("A", &[1, 1]));
            f.elapsed(11);
            f.fact(6, None, fact("A", &[2, 2]));
            assert_eq!(f.sinks.get(), None, "handed before the end of the input");
        });
        assert_eq!(got.highest_named, Some(11));
        assert_eq!(run(false, Vec::new(), |_| {}).highest_named, None);
        assert_eq!(run(true, Vec::new(), |_| {}).highest_named, None);
    }

    #[test]
    fn a_fact_with_ts_gives_its_timestamp_then_its_payload() {
        let got = run(false, Vec::new(), |f| {
            let fed = f.fact(0, Some(30), fact("A", &[1, 2]));
            assert_eq!(fed, FactFed { admitted: true, gave_ts: true });
            let again = f.fact(0, Some(30), fact("A", &[3, 4]));
            assert_eq!(again, FactFed { admitted: true, gave_ts: false });
        });
        assert_eq!(got.time, vec![(TimePoint(0), vec![30])]);
        assert_eq!(
            got.data.iter().flat_map(|(t, d)| d.iter().map(move |x| (t.clone(), x.clone()))).collect::<Vec<_>>(),
            vec![(TimePoint(0), fact("A", &[1, 2])), (TimePoint(0), fact("A", &[3, 4]))]
        );
        assert!(got.counters.is_clean());
    }

    /// A timestamp line gives its time point its timestamp as a fact line
    /// with `ts=` does, and no fact: also to a time point whose fact line
    /// came without one, and to one without facts. The first timestamp of a
    /// time point stays; a later one, from either kind of line, is ignored.
    #[test]
    fn a_timestamp_line_gives_a_timestamp_and_no_fact() {
        let got = run(false, Vec::new(), |f| {
            assert_eq!(f.timestamp_line(0, 0), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.timestamp_line(1, 10), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(1, Some(11), fact("A", &[1, 1])), FactFed { admitted: true, gave_ts: false });
            assert_eq!(f.fact(2, None, fact("A", &[2, 2])), FactFed { admitted: true, gave_ts: false });
            assert_eq!(f.timestamp_line(2, 20), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.timestamp_line(2, 21), FactFed { admitted: true, gave_ts: false });
            assert_eq!(f.timestamp_line(3, 30), FactFed { admitted: true, gave_ts: true });
        });
        assert_eq!(
            got.time,
            vec![(TimePoint(0), vec![0]), (TimePoint(1), vec![10]), (TimePoint(2), vec![20]), (TimePoint(3), vec![30])]
        );
        assert_eq!(
            got.data.iter().flat_map(|(t, d)| d.iter().map(move |x| (t.clone(), x.clone()))).collect::<Vec<_>>(),
            vec![(TimePoint(1), fact("A", &[1, 1])), (TimePoint(2), fact("A", &[2, 2]))]
        );
        assert!(got.counters.is_clean());
    }

    /// A timestamp line at a time point a claim settled, or below the
    /// watermark, is late as a fact line there is: dropped with a warning,
    /// its timestamp not given, and counted apart from the facts. The claims
    /// settled 0 to 3 without a timestamp, which the guard counts. Under
    /// `--tp-eq-ts` one whose timestamp is not its time point is dropped, and
    /// one that keeps the promise names its time point.
    #[test]
    fn a_timestamp_line_follows_the_rules_of_a_fact_line() {
        let got = run(false, Vec::new(), |f| {
            f.elapsed(2);
            assert_eq!(f.timestamp_line(2, 20), FactFed { admitted: true, gave_ts: false });
            assert!(f.watermark(4));
            assert_eq!(f.timestamp_line(3, 30), FactFed::default());
        });
        assert!(got.time.is_empty() && got.data.is_empty());
        assert_eq!(got.counters, SourceCounters { late_timestamp_lines: 2, settled_without_timestamp: 4, ..Default::default() });
        let got = run(true, Vec::new(), |f| {
            assert_eq!(f.timestamp_line(5, 5), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.timestamp_line(7, 9), FactFed::default());
            assert_eq!(f.timestamp_line(7, 7), FactFed { admitted: true, gave_ts: true });
        });
        assert_eq!(spelled(&got.time), vec![(true, 5, 5, vec![5]), (false, 6, 7, vec![6])]);
        assert!(got.data.is_empty());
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
    /// claim gives none either, but it names the time point it settles, which
    /// joins the trace together with the empty time point below it: one time
    /// message for both.
    #[test]
    fn an_elapse_keeps_the_timestamp_a_fact_gave() {
        let got = run(false, Vec::new(), |f| {
            f.fact(0, Some(20), fact("A", &[1, 2]));
            f.elapsed(0);
        });
        assert_eq!(got.time, vec![(TimePoint(0), vec![20])]);
        assert_eq!(got.data, vec![(TimePoint(0), vec![fact("A", &[1, 2])])]);
        assert!(got.counters.is_clean());
        let got = run(true, Vec::new(), |f| {
            f.fact(1, None, fact("A", &[1, 2]));
            f.elapsed(1);
            f.elapsed(3);
        });
        assert_eq!(spelled(&got.time), vec![(true, 1, 1, vec![1]), (false, 2, 3, vec![2])]);
        assert!(got.counters.is_clean());
    }

    /// The timestamp contract, checked at the source: a WATERMARK, an ELAPSED
    /// claim or the end of the input that settles a time point without a
    /// timestamp is counted, with or without facts there; the trace starts at
    /// 0 and ends at the highest time point named. The run goes on: the facts
    /// and timestamps go out as without the check. Data before its timestamp
    /// is in contract and counts nothing, nor does a time point the input
    /// gave its timestamp before settling it. A timestamp line after its time
    /// point settled is a late timestamp line. Under `--tp-eq-ts` every time
    /// point has its timestamp by the promise, so nothing counts.
    #[test]
    fn time_points_settled_without_a_timestamp_are_counted() {
        let script = |f: &mut InputFeeder| {
            f.fact(0, Some(0), fact("A", &[1, 1]));
            f.fact(1, None, fact("A", &[2, 2]));
            // 1 has no timestamp
            f.elapsed(1);
            f.fact(3, Some(30), fact("A", &[3, 3]));
            f.timestamp_line(4, 40);
            // settles 0 and 2: 2, which no line names, has no timestamp
            assert!(f.watermark(3));
            // late: 1 is settled
            assert_eq!(f.timestamp_line(1, 10), FactFed::default());
            f.fact(5, None, fact("A", &[4, 4]));
            f.fact(6, None, fact("A", &[5, 5]));
            f.timestamp_line(6, 60);
            // 7 has neither facts nor a timestamp
            f.elapsed(7);
            // late: 7 is settled
            f.timestamp_line(7, 70);
            // the end of the input settles 3 to 6: 5 has no timestamp
        };
        let got = run(false, Vec::new(), script);
        assert_eq!(got.counters, SourceCounters { late_timestamp_lines: 2, settled_without_timestamp: 4, ..Default::default() });
        assert!(!SourceCounters { settled_without_timestamp: 0, ..got.counters }.is_clean(), "a late timestamp line is dropped");
        assert!(!SourceCounters { late_timestamp_lines: 0, ..got.counters }.is_clean(), "a time point settled without a timestamp is flagged");
        assert_eq!(got.time.iter().map(|(_, ts)| ts[0]).collect::<Vec<_>>(), [0, 30, 40, 60]);
        assert_eq!(got.data.iter().map(|(_, d)| d.len()).sum::<usize>(), 5);
        let in_contract = run(false, Vec::new(), |f| {
            f.fact(1, None, fact("A", &[1, 1]));
            f.timestamp_line(0, 0);
            f.timestamp_line(1, 10);
            f.elapsed(1);
            f.fact(2, Some(20), fact("A", &[2, 2]));
            assert!(f.watermark(2));
            f.timestamp_line(3, 30);
            f.elapsed(3);
        });
        assert!(in_contract.counters.is_clean(), "{:?}", in_contract.counters);
        let got = run(true, Vec::new(), |f| {
            f.fact(1, None, fact("A", &[1, 1]));
            f.elapsed(1);
            assert!(f.watermark(3));
            f.elapsed(7);
            f.fact(9, None, fact("A", &[2, 2]));
        });
        assert!(got.counters.is_clean(), "{:?}", got.counters);
    }

    /// The time messages as (stamped at one time point, lo, hi, payload):
    /// `==` on `TDataTime` compares bounds only.
    fn spelled(time: &[(TDataTime, Vec<usize>)]) -> Vec<(bool, usize, usize, Vec<usize>)> {
        time.iter()
            .map(|(t, payload)| {
                let (lo, hi) = t.bounds().unwrap();
                (matches!(t, TimePoint(_)), lo, hi, payload.clone())
            })
            .collect()
    }

    /// Under `--tp-eq-ts` every live time point the input names joins the
    /// trace, with every time point between it and the trace: the time points
    /// that join together go out as one time message, stamped with their
    /// range and carrying the first one's number. In the order the trace
    /// grows: the empty time points between two facts with the second fact, a
    /// time point only a claim settles, one below the first fact that a later
    /// fact names, the time points up to a WATERMARK's highest, and a claim
    /// ten billion time points ahead, as one message. A claim of a settled
    /// time point adds none, and neither does a fact inside the trace.
    #[test]
    fn tp_eq_ts_names_each_range_that_joins_the_trace_in_one_message() {
        let far = 10_000_000_000usize;
        let got = run(true, Vec::new(), move |f| {
            assert_eq!(f.fact(4, None, fact("A", &[1, 1])), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(7, Some(7), fact("A", &[2, 2])), FactFed { admitted: true, gave_ts: true });
            assert_eq!(f.fact(5, None, fact("A", &[3, 3])), FactFed { admitted: true, gave_ts: false });
            f.elapsed(9);
            assert_eq!(f.fact(2, None, fact("A", &[4, 4])), FactFed { admitted: true, gave_ts: true });
            assert!(f.watermark(13));
            f.elapsed(1);
            assert!(!f.timestamp(8, 8), "inside the trace already");
            f.elapsed(far);
        });
        assert_eq!(
            spelled(&got.time),
            vec![
                (true, 4, 4, vec![4]),
                (false, 5, 7, vec![5]),
                (false, 8, 9, vec![8]),
                (false, 2, 3, vec![2]),
                (false, 10, 12, vec![10]),
                (false, 13, far, vec![13]),
            ]
        );
        assert!(got.counters.is_clean(), "{:?}", got.counters);
    }

    /// A WATERMARK names the highest time point it settles: before any fact
    /// it starts the trace there, below the trace it grows it down to there.
    /// Nothing below the trace gets a time message.
    #[test]
    fn tp_eq_ts_a_watermark_names_its_highest_time_point() {
        let got = run(true, Vec::new(), |f| {
            assert!(f.watermark(5));
            f.elapsed(2);
            f.fact(6, None, fact("A", &[1, 1]));
        });
        assert_eq!(spelled(&got.time), vec![(true, 4, 4, vec![4]), (false, 5, 6, vec![5])]);
        let got = run(true, Vec::new(), |f| {
            f.fact(6, None, fact("A", &[1, 1]));
            assert!(f.watermark(4));
        });
        assert_eq!(spelled(&got.time), vec![(true, 6, 6, vec![6]), (false, 3, 5, vec![3])]);
    }

    /// Without `--tp-eq-ts` no claim gives a timestamp, however far it lies.
    #[test]
    fn without_the_flag_a_claim_gives_no_timestamp() {
        let got = run(false, Vec::new(), move |f| {
            f.elapsed(30_000_000_000);
            assert!(f.watermark(40_000_000_000));
        });
        assert!(got.time.is_empty(), "without the flag a claim gives no timestamp");
    }

    /// A watermark forgets the timestamps below it: a line there is dropped,
    /// so none is asked for again. Above it a time point keeps its first.
    #[test]
    fn a_watermark_forgets_the_timestamps_below_it() {
        let got = run(false, Vec::new(), |f| {
            for tp in 0..6 {
                assert_eq!(f.timestamp_line(tp, 10 * tp), FactFed { admitted: true, gave_ts: true });
            }
            assert!(f.watermark(4));
            assert_eq!(f.timestamps.keys().copied().collect::<Vec<_>>(), [4, 5]);
            assert_eq!(f.timestamp_line(5, 51), FactFed { admitted: true, gave_ts: false });
            assert_eq!(f.timestamp_line(3, 31), FactFed::default());
        });
        assert_eq!(got.time.into_iter().map(|(_, ts)| ts).collect::<Vec<_>>(), (0..6).map(|tp| vec![10 * tp]).collect::<Vec<_>>());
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
        // Pre-fed out of tp/ts order: check_ts would flag 1 -> 1 against 0 -> 9.
        let got = run(false, Vec::new(), |f| {
            f.prefeed_timestamp(0, 9);
            f.prefeed_timestamp(1, 1);
            f.prefeed_timestamp(0, 9);
            assert_eq!(f.counters().ts_violations, 0);
            // a later timestamp of its own is checked against nothing pre-fed
            assert!(!f.timestamp(0, 9), "already given");
        });
        assert_eq!(got.time, vec![(TimePoint(0), vec![9]), (TimePoint(1), vec![1])]);
        assert!(got.counters.is_clean());
    }

    /// The warm-up samples only the timestamps the feed gives, in file order:
    /// none of a line below the WATERMARK in force (a regressing one leaves
    /// it), of a segment without facts or, under `--tp-eq-ts`, of a line
    /// whose timestamp is not its time point, and of a time point only the
    /// first.
    #[test]
    fn the_warm_up_samples_only_timestamps_the_feed_gives() {
        let a = || vec![fact("A", &[1, 1])];
        let segments = [
            Segment::Seg(0, Some(0), a()),
            Segment::Timestamp(1, 1),
            Segment::Timestamp(1, 3),
            Segment::Seg(2, None, a()),
            Segment::Seg(2, Some(4), a()),
            Segment::Seg(5, Some(5), Vec::new()),
            Segment::Epoch(4),
            Segment::Timestamp(3, 3),
            Segment::Epoch(2),
            Segment::Seg(3, Some(5), a()),
            Segment::Timestamp(6, 7),
            Segment::Seg(8, Some(8), a()),
        ];
        assert_eq!(warm_up_timestamps(&segments, false), [(0, 0), (1, 1), (2, 4), (6, 7), (8, 8)]);
        assert_eq!(warm_up_timestamps(&segments, true), [(0, 0), (1, 1), (8, 8)]);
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
