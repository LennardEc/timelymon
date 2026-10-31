//! One monitored run in this process: the dataflow as the monitor builds it,
//! fed a [`Schedule`] through the monitor's own [`InputFeeder`], with every
//! output event captured per worker.

use std::path::Path;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use timely::dataflow::operators::capture::{Capture, Event, EventPusher};
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::Probe;

use super::cell::{Cell, InputMode, TsPlacement};
use super::schedule::{Delivery, Schedule, TimestampSource};
use super::trace::Trace;
use crate::progress::{release_drain, InputFeeder, SourceCounters};
use crate::tools::claims::ClaimLine;
use crate::types::{default_options, OperatorOptions, TDataTime, TransmissionType, Valuation};
use crate::{create_dataflow, parse_formula};

/// The monitor flags verify varies. `tp_eq_ts` changes the trace: every time
/// point from the lowest to the highest one the input names has its number as
/// timestamp, the empty ones included, so a flag set with it is judged
/// against VeriMon on that trace (`LogTimestamps::identity`) and a reference
/// run under it; the others give the same verdicts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MonitorFlags {
    pub tp_eq_ts: bool,
    pub eager_neg_since: bool,
    pub merged_connectives: bool,
}

impl MonitorFlags {
    /// verify's options (`default_options`, as always) with the signature and
    /// these flags.
    pub fn options(&self, sig: &Path) -> OperatorOptions {
        let mut options = default_options();
        options.set_signature_file(Some(sig.to_string_lossy().into_owned()));
        options.set_merged_connectives(self.merged_connectives);
        options.set_tp_eq_ts(self.tp_eq_ts);
        options.set_lazy_neg_since(!self.eager_neg_since);
        options
    }

    /// Where a run under these flags takes its timestamps from.
    pub fn timestamp_source(&self) -> TimestampSource {
        if self.tp_eq_ts {
            TimestampSource::Identity
        } else {
            TimestampSource::Deliveries
        }
    }

    /// Whether a cell applies under these flags: with `--tp-eq-ts` the facts
    /// carry ts = tp, so only the placements `first` and `with-facts` remain.
    pub fn admits(&self, cell: &Cell) -> bool {
        !self.tp_eq_ts || matches!(cell.placement, TsPlacement::First | TsPlacement::WithFacts)
    }

    /// `plain`, or the set flags joined with `+`.
    pub fn label(&self) -> String {
        let set: Vec<&str> = [
            (self.tp_eq_ts, "tp-eq-ts"),
            (self.eager_neg_since, "eager-neg-since"),
            (self.merged_connectives, "merged-connectives"),
        ]
        .into_iter()
        .filter_map(|(on, name)| on.then_some(name))
        .collect();
        if set.is_empty() {
            "plain".to_string()
        } else {
            set.join("+")
        }
    }
}

/// When worker 0 steps while it feeds a schedule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepCadence {
    /// One step per this many facts.
    pub batch: usize,
    /// A release drain after every claim, as the monitor's stdin loop does.
    pub drain_after_claim: bool,
}

impl StepCadence {
    /// verify's historical cadence (500 facts per step for `ooo-tuple` and
    /// `delay`, every segment otherwise); claims drain except in the
    /// historical cells, which keep verify's historical stepping.
    pub fn default_for(cell: &Cell) -> StepCadence {
        StepCadence {
            batch: if matches!(cell.order, InputMode::OooTuple | InputMode::Delay) { 500 } else { 1 },
            drain_after_claim: !cell.is_legacy(),
        }
    }
}

pub type OutputEvent = Event<TDataTime, Vec<TransmissionType>>;

/// What one run produced.
pub struct CapturedRun {
    pub workers: usize,
    pub elapsed_s: f64,
    /// Worker 0's source guard.
    pub counters: SourceCounters,
    /// Per worker, in the order its capture operator pushed them.
    pub events: Vec<Vec<OutputEvent>>,
}

impl CapturedRun {
    /// Every verdict, as (tp, valuation) per time point of each payload range.
    pub fn verdicts(&self) -> impl Iterator<Item = (usize, &Valuation)> {
        self.events
            .iter()
            .flatten()
            .flat_map(|e| match e {
                Event::Messages(_, data) => data.as_slice(),
                Event::Progress(_) => &[],
            })
            .flat_map(|record| record_verdicts(record))
    }
}

/// The verdicts of one output record: its valuation at every time point of
/// its ranges.
pub fn record_verdicts(record: &TransmissionType) -> impl Iterator<Item = (usize, &Valuation)> {
    let (val, ranges) = record;
    ranges.iter().flat_map(move |r| (r.start()..=r.end()).map(move |tp| (tp, val)))
}

/// The capture sink of one worker: tags each event with the worker.
pub struct WorkerEvents {
    worker: usize,
    tx: Sender<(usize, OutputEvent)>,
}

impl EventPusher<TDataTime, Vec<TransmissionType>> for WorkerEvents {
    fn push(&mut self, event: OutputEvent) {
        // The receiver lives until the run is collected; a send can only fail
        // after that, when nothing reads the events any more.
        let _ = self.tx.send((self.worker, event));
    }
}

/// Runs `formula` over `schedule` on `workers` workers. Worker 0 feeds; the
/// trace already applied the signature, so the feeder applies none.
pub fn run_in_process(
    formula: &str,
    flags: &MonitorFlags,
    sig: &Path,
    trace: Arc<Trace>,
    schedule: Arc<Schedule>,
    workers: usize,
    cadence: &StepCadence,
) -> CapturedRun {
    let (tx, rx) = mpsc::channel();
    let tx = Arc::new(Mutex::new(tx));
    let formula = formula.to_string();
    let options = flags.options(sig);
    let tp_eq_ts = flags.tp_eq_ts;
    let cadence = *cadence;
    let started = Instant::now();
    let guards = timely::execute(crate::progress::timely_config(workers), move |worker| {
        let index = worker.index();
        let tx = tx.lock().unwrap().clone();
        let (data, data_cap, time, time_cap, _probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
            let ((time, time_cap), time_stream) = scope.new_unordered_input();
            let ((data, data_cap), stream) = scope.new_unordered_input();
            let (_attrs, output) = create_dataflow::<TDataTime>(parse_formula(&formula), stream, time_stream, options.clone());
            let (probe, output) = output.probe();
            output.capture_into(WorkerEvents { worker: index, tx });
            (data, data_cap, time, time_cap, probe)
        });
        if index != 0 {
            return None;
        }
        let mut feeder = InputFeeder::new(data, data_cap, time, time_cap, tp_eq_ts, Vec::new(), options.highest_named());
        let prefeed = schedule.cell().placement == TsPlacement::First;
        let mut since_step = 0usize;
        for item in schedule.items() {
            match item {
                Delivery::Facts { span, with_ts } => {
                    let point = trace.point(span.point);
                    let facts = trace.facts(span).to_vec();
                    since_step += facts.len();
                    feeder.segment(point.tp, if *with_ts { point.ts } else { None }, facts);
                    if since_step >= cadence.batch {
                        worker.step();
                        since_step = 0;
                    }
                }
                Delivery::Timestamp { point } => {
                    let point = trace.point(*point);
                    let ts = point.ts.expect("a timestamp delivery of a point with a timestamp");
                    if prefeed {
                        feeder.prefeed_timestamp(point.tp, ts);
                    } else {
                        feeder.timestamp(point.tp, ts);
                    }
                }
                Delivery::Claim(claim) => {
                    match *claim {
                        ClaimLine::Watermark(w) => {
                            feeder.watermark(w);
                        }
                        ClaimLine::Elapsed(tp) => feeder.elapsed(tp),
                    }
                    if cadence.drain_after_claim {
                        release_drain(worker);
                    }
                }
            }
        }
        Some(feeder.finish())
    })
    .unwrap_or_else(|e| panic!("cannot start {workers} timely worker(s): {e}"));
    let mut counters = None;
    for (w, result) in guards.join().into_iter().enumerate() {
        match result {
            Ok(c) => counters = counters.or(c),
            Err(e) => panic!("timely worker {w} failed: {e}"),
        }
    }
    let elapsed_s = started.elapsed().as_secs_f64();
    let mut events: Vec<Vec<OutputEvent>> = (0..workers).map(|_| Vec::new()).collect();
    for (w, event) in rx.iter() {
        events[w].push(event);
    }
    CapturedRun {
        workers,
        elapsed_s,
        counters: counters.expect("worker 0 reports its source counters"),
        events,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::cell::Cell;
    use crate::tools::verify::schedule::ScheduleKnobs;
    use crate::tools::verify::trace::TraceSource;
    use std::collections::BTreeSet;

    fn verdicts(run: &CapturedRun) -> BTreeSet<(usize, String)> {
        run.verdicts().map(|(tp, v)| (tp, format!("{v:?}"))).collect()
    }

    /// The same verdicts in every placement and claim mode on one worker, and
    /// a clean guard; two workers capture per worker. (Multi-worker verdicts
    /// are what `verify` itself checks, not something this sanity test pins.)
    #[test]
    fn placements_and_claims_keep_the_verdicts() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let sig = root.join("data/Linear/sig.sig");
        let trace = Arc::new(
            Trace::read(&TraceSource::new(root.join("data/OpenBugs/t3_ties.csv")), &[]).unwrap(),
        );
        let formula = "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)";
        let flags = MonitorFlags::default();
        let run = |key: &str, workers: usize| {
            let cell = Cell::parse(key).unwrap();
            let (s, _) = Schedule::build(&trace, &cell, &ScheduleKnobs::default(), 3, None, flags.timestamp_source());
            run_in_process(formula, &flags, &sig, trace.clone(), Arc::new(s), workers, &StepCadence::default_for(&cell))
        };
        let reference = run("in-order/first/none", 1);
        assert!(!verdicts(&reference).is_empty());
        for key in ["in-order/first/epoch", "as-is/with-facts/watermark", "ooo-tuple/late/both", "reverse/late/islands", "delay/shuffled/elapsed"] {
            let r = run(key, 1);
            assert!(r.counters.is_clean(), "{key}: {:?}", r.counters);
            assert_eq!(verdicts(&r), verdicts(&reference), "{key}");
            assert_eq!(r.events.len(), 1);
        }
        let two = run("in-order/first/epoch", 2);
        assert_eq!(two.events.len(), 2);
        assert!(two.counters.is_clean());
        assert_eq!(verdicts(&two), verdicts(&reference));
        assert_eq!(MonitorFlags { tp_eq_ts: true, merged_connectives: true, ..Default::default() }.label(), "tp-eq-ts+merged-connectives");
        assert_eq!(flags.label(), "plain");
    }
}
