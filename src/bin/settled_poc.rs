//! Proof of concept: does a settled SET actually deliver verdicts EARLIER than a
//! prefix, end to end through a dataflow?
//!
//! The unit tests on `split_stash_by_set` prove the GATE releases more. They do
//! not prove the dataflow delivers those verdicts sooner, and that is the whole
//! claim of set-shaped progress. The risk they cannot see is the capability: an
//! operator may only emit at times its held capability covers, so a gate that
//! releases early is worthless if emission is still serialised behind a floor.
//!
//! Design:
//!   * the timestamp is a closed tp INTERVAL under reverse containment, so a
//!     frontier is a set of pairwise non-nested intervals = the LIVE tps, and the
//!     SETTLED set is its complement, which can have gaps;
//!   * the operator is the REAL anti-join state machine
//!     (`AntiSatisfactionSequenceAlpha`, `split_stash_by_set`), unchanged;
//!   * the beta source holds ONE CAPABILITY PER PENDING ISLAND rather than one
//!     scalar floor, which is what puts a gap in the frontier at all.
//!
//! Two runs over the same fixture:
//!   --islands   beta source holds the complement of the elapsed set
//!   --floor     beta source holds a single Rng(floor, TOP), the scalar control
//! Both print `step<TAB>tp<TAB>tuple` per verdict. Diff the step column.
//!
//! On data/Regression/pf_straggler.csv, tp 0 never elapses and tps 1..299 do, so
//! the floor is pinned at 0 for the whole run: the control should emit nothing
//! until the end, the island run should emit as the trace elapses.

use std::cmp::Ordering;
use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::order::PartialOrder;
use timely::progress::timestamp::{PathSummary, Refines};
use timely::progress::Timestamp;

use ooomonitor::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_satisfaction_sequence_alpha, AntiSatisfactionSequenceAlpha,
};
use ooomonitor::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use ooomonitor::types::Intervals::{Interval, Literal};
use ooomonitor::types::{Intervals, TransmissionRange};

const TOP: u64 = u64::MAX;

/// Closed tp interval `[lo, hi]` ordered by REVERSE CONTAINMENT:
/// `Rng(a,b) <= Rng(c,d)` iff `a <= c && d <= b`.
///
/// `Rng(t,t)` is an exact hold on one time-point, `Rng(f,TOP)` a floor,
/// `Rng(0,TOP)` the unique minimum. Distinct point times are INCOMPARABLE, which
/// is what lets an antichain describe a live set with gaps.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
struct Rng(u64, u64);

impl Rng {
    fn at(t: u64) -> Self {
        Rng(t, t)
    }
    fn covers(&self, t: u64) -> bool {
        self.0 <= t && t <= self.1
    }
}

impl Ord for Rng {
    fn cmp(&self, o: &Self) -> Ordering {
        // (lo asc, hi desc) is a linear EXTENSION of the partial order, which is
        // all `Timestamp` requires: less_equal implies Ord <=, not the converse.
        (self.0, Reverse(self.1)).cmp(&(o.0, Reverse(o.1)))
    }
}
impl PartialOrd for Rng {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl PartialOrder for Rng {
    fn less_equal(&self, o: &Self) -> bool {
        self.0 <= o.0 && o.1 <= self.1
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
struct Id;
impl PartialOrder for Id {
    fn less_equal(&self, _o: &Self) -> bool {
        true
    }
}
impl PathSummary<Rng> for Id {
    fn results_in(&self, src: &Rng) -> Option<Rng> {
        Some(*src)
    }
    fn followed_by(&self, _o: &Self) -> Option<Self> {
        Some(Id)
    }
}
impl Timestamp for Rng {
    type Summary = Id;
    fn minimum() -> Self {
        Rng(0, TOP)
    }
}
impl Refines<()> for Rng {
    fn to_inner(_: ()) -> Self {
        Self::minimum()
    }
    fn to_outer(self) {}
    fn summarize(_: Id) {}
}

/// The settled set as the COMPLEMENT of the frontier's live intervals.
///
/// The `Rng` twin of `relational_operators::settled_set_of`: same shape, same
/// job, different timestamp. Over a totally ordered timestamp the antichain holds
/// one element and this yields a prefix; here it yields gaps.
fn settled_set_of_rng(live: &[Rng], upto: u64) -> Vec<Intervals> {
    let mut ivs: Vec<(u64, u64)> = live.iter().map(|r| (r.0, r.1)).collect();
    ivs.sort();
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for (lo, hi) in ivs {
        if lo > cursor {
            let end = (lo - 1).min(upto);
            if cursor <= end {
                out.push(mk(cursor, end));
            }
        }
        cursor = cursor.max(hi.saturating_add(1));
        if cursor > upto {
            return out;
        }
    }
    if cursor <= upto {
        out.push(mk(cursor, upto));
    }
    out
}

fn mk(a: u64, b: u64) -> Intervals {
    if a == b {
        Literal(a as usize)
    } else {
        Interval(a as usize, b as usize)
    }
}

type Fact = (u64, Vec<String>); // (tp, tuple)

/// Minimal fixture reader: `A, tp=..., ts=..., x0=..., x1=...` and
/// `>ELAPSED n @ t<` / `>ELAPSED a..b @ ...<`.
fn read_fixture(path: &str) -> (Vec<Fact>, Vec<Fact>, Vec<(u64, u64)>) {
    let text = std::fs::read_to_string(path).expect("fixture");
    let (mut alpha, mut beta, mut elapsed) = (Vec::new(), Vec::new(), Vec::new());
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('>') {
            let body = line.trim_start_matches('>').trim_end_matches('<');
            let body = body.trim().trim_start_matches("ELAPSED").trim();
            let range = body.split('@').next().unwrap_or("").trim();
            let (lo, hi) = match range.split_once("..") {
                Some((a, b)) => (a.trim().parse().unwrap_or(0), b.trim().parse().unwrap_or(0)),
                None => {
                    let v = range.parse().unwrap_or(0);
                    (v, v)
                }
            };
            elapsed.push((lo, hi));
            continue;
        }
        let mut parts = line.split(',').map(|p| p.trim());
        let Some(pred) = parts.next() else { continue };
        let mut tp = None;
        let mut vals = Vec::new();
        for p in parts {
            if let Some(v) = p.strip_prefix("tp=") {
                tp = v.parse::<u64>().ok();
            } else if let Some(v) = p.strip_prefix("ts=") {
                let _ = v;
            } else if let Some((_, v)) = p.split_once('=') {
                vals.push(v.to_string());
            }
        }
        let Some(tp) = tp else { continue };
        match pred {
            "A" => alpha.push((tp, vals)),
            "B" => beta.push((tp, vals)),
            _ => {}
        }
    }
    (alpha, beta, elapsed)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let islands = !args.iter().any(|a| a == "--floor");
    let fixture = args
        .iter()
        .position(|a| a == "--log")
        .and_then(|i| args.get(i + 1).cloned())
        .unwrap_or_else(|| "data/Regression/pf_straggler.csv".to_string());

    let (alpha, beta, elapsed) = read_fixture(&fixture);
    let max_tp = alpha
        .iter()
        .chain(beta.iter())
        .map(|(tp, _)| *tp)
        .max()
        .unwrap_or(0);

    eprintln!(
        "# mode={} fixture={} alpha={} beta={} elapse_markers={} max_tp={}",
        if islands { "islands" } else { "floor" },
        fixture,
        alpha.len(),
        beta.len(),
        elapsed.len(),
        max_tp
    );

    // (step, tp, tuple) for every verdict, recorded at emission time
    let log: Arc<Mutex<Vec<(usize, u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let log_op = Arc::clone(&log);
    let step_ctr: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let step_op = Arc::clone(&step_ctr);

    timely::execute_directly(move |worker| {
        let ((mut a_in, a_cap), (mut b_in, b_cap)) = worker.dataflow::<Rng, _, _>(|scope| {
            let ((a_handle, a_cap), a_stream) = scope.new_unordered_input::<Fact>();
            let ((b_handle, b_cap), b_stream) = scope.new_unordered_input::<Fact>();

            let mut builder = OperatorBuilder::new("anti-join-settled".to_string(), scope.clone());
            let mut a_input = builder.new_input(a_stream, Pipeline);
            let mut b_input = builder.new_input(b_stream, Pipeline);

            builder.build(move |mut caps| {
                // one output capability at the minimum: it covers every tp, so
                // emission is never the thing being measured here
                let out_cap = caps.pop();
                let _ = &out_cap;
                // the REAL anti-join state, one per key
                let mut alphas: HashMap<Vec<String>, Box<dyn AntiSatisfactionSequenceAlpha>> =
                    HashMap::new();
                let mut betas: HashMap<Vec<String>, Vec<u64>> = HashMap::new();

                move |frontiers| {
                    let step = *step_op.lock().unwrap();

                    a_input.for_each_time(|_t, data| {
                        for (tp, tuple) in data.flat_map(|d| d.drain(..)) {
                            alphas
                                .entry(tuple)
                                .or_insert_with(init_anti_satisfaction_sequence_alpha)
                                .insert_alpha(
                                    vec![TransmissionRange::Single(tp as usize)],
                                    BetaFrontierInfo::NoneElapsed,
                                );
                        }
                    });
                    b_input.for_each_time(|_t, data| {
                        for (tp, tuple) in data.flat_map(|d| d.drain(..)) {
                            betas.entry(tuple).or_default().push(tp);
                        }
                    });

                    // THE POINT: settledness read off the beta input's frontier
                    let live: Vec<Rng> = frontiers[1].frontier().iter().copied().collect();
                    let settled = settled_set_of_rng(&live, max_tp);

                    if !settled.is_empty() {
                        for (tuple, state) in alphas.iter_mut() {
                            let released =
                                state.insert_alpha(vec![], BetaFrontierInfo::Elapsed(&settled));
                            for r in released {
                                let (lo, hi) = match r {
                                    TransmissionRange::Single(a) => (a, a),
                                    TransmissionRange::Multiple(a, b) => (a, b),
                                };
                                for tp in lo..=hi {
                                    // anti-join: keep the alpha positions where
                                    // this key has no beta
                                    let killed = betas
                                        .get(tuple)
                                        .map(|v| v.contains(&(tp as u64)))
                                        .unwrap_or(false);
                                    if !killed {
                                        log_op.lock().unwrap().push((
                                            step,
                                            tp as u64,
                                            format!("{:?}", tuple),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            });

            ((a_handle, a_cap), (b_handle, b_cap))
        });

        // feed every fact under an exact per-tp capability
        for (tp, tuple) in alpha.iter() {
            a_in.activate().session(&a_cap.delayed(&Rng::at(*tp))).give((*tp, tuple.clone()));
        }
        for (tp, tuple) in beta.iter() {
            b_in.activate().session(&b_cap.delayed(&Rng::at(*tp))).give((*tp, tuple.clone()));
        }
        drop(a_cap);

        // The beta capability is what carries settledness. Replay the elapse
        // markers, holding the COMPLEMENT of the elapsed set as capabilities.
        let mut elapsed_set: Vec<(u64, u64)> = Vec::new();
        let mut held: Vec<_> = vec![b_cap];
        for (lo, hi) in elapsed.iter() {
            elapsed_set.push((*lo, *hi));
            elapsed_set.sort();

            if islands {
                // hold one capability per PENDING island: the complement
                let mut pending: Vec<(u64, u64)> = Vec::new();
                let mut cursor = 0u64;
                for (l, h) in elapsed_set.iter() {
                    if *l > cursor {
                        pending.push((cursor, l - 1));
                    }
                    cursor = cursor.max(h + 1);
                }
                pending.push((cursor, TOP));
                // Mint each new island from whichever HELD capability covers it.
                // The pending set only shrinks, so under reverse containment
                // every new island is contained in an old one, i.e. old <= new,
                // so a covering capability always exists. Minting from held[0]
                // instead is wrong the moment held[0] is the straggler island:
                // Rng(0,0) cannot be delayed to the tail.
                let new_held: Vec<_> = pending
                    .iter()
                    .filter_map(|(l, h)| {
                        let target = Rng(*l, *h);
                        held.iter()
                            .find(|c| c.time().less_equal(&target))
                            .map(|c| c.delayed(&target))
                    })
                    .collect();
                if !new_held.is_empty() {
                    held = new_held;
                }
            }
            // --floor: hold the original Rng(0,TOP); the floor never advances
            // because tp 0 never elapses, which is exactly the control.

            *step_ctr.lock().unwrap() += 1;
            worker.step();
        }
        drop(held);
        for _ in 0..40 {
            *step_ctr.lock().unwrap() += 1;
            worker.step();
        }
    });

    let l = log.lock().unwrap();
    let mut first: HashMap<(u64, String), usize> = HashMap::new();
    for (step, tp, tuple) in l.iter() {
        first.entry((*tp, tuple.clone())).or_insert(*step);
    }
    let mut rows: Vec<_> = first.into_iter().collect();
    rows.sort_by_key(|((tp, _), step)| (*step, *tp));
    println!("# verdicts={} (step, tp, tuple), first emission per (tp,tuple)", rows.len());
    let all = args.iter().any(|a| a == "--all");
    for ((tp, tuple), step) in rows.iter().take(if all { usize::MAX } else { 20 }) {
        println!("{step}\t{tp}\t{tuple}");
    }
    if !all && rows.len() > 20 {
        let last = rows.last().unwrap();
        println!("...\n{}\t{}\t{}", last.1, (last.0).0, (last.0).1);
    }
    let steps: Vec<usize> = rows.iter().map(|(_, s)| *s).collect();
    if !steps.is_empty() {
        let med = steps[steps.len() / 2];
        println!(
            "# SUMMARY mode={} verdicts={} first_step={} median_step={} last_step={}",
            if islands { "islands" } else { "floor" },
            rows.len(),
            steps.iter().min().unwrap(),
            med,
            steps.iter().max().unwrap()
        );
    } else {
        println!("# SUMMARY mode={} verdicts=0", if islands { "islands" } else { "floor" });
    }
}
