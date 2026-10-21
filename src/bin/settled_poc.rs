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
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::OutputBuilder;
use timely::dataflow::operators::CapabilitySet;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::order::PartialOrder;
use timely::progress::timestamp::{PathSummary, Refines};
use timely::progress::Timestamp;

use ooomonitor::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_satisfaction_sequence_alpha, AntiSatisfactionSequenceAlpha,
};
use ooomonitor::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use ooomonitor::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use ooomonitor::types::Intervals::{Interval, Literal};
use ooomonitor::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
use ooomonitor::parser::formula_syntax_tree::{Arg, Constant, Formula};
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
type Dated = (u64, u64); // (tp, ts)

/// The fixture as the monitor reads it, through its own parser: facts of `A`
/// and `B` (other predicates are skipped), the timestamps its fact and
/// timestamp lines give, `>ELAPSED tp<` claims and
/// `>WATERMARK wm<` lines (which settle every tp below `wm`). An elapse gives
/// no timestamp; a line in the old spelling `>ELAPSED tp @ ts<` stops the
/// reading, as it stops the monitor, and a line the parser cannot read is
/// warned about and skipped, as the monitor does.
fn read_fixture(path: &str) -> (Vec<Fact>, Vec<Fact>, Vec<(u64, u64)>, Vec<Dated>) {
    let text = std::fs::read_to_string(path).expect("fixture");
    let (mut alpha, mut beta, mut elapsed) = (Vec::new(), Vec::new(), Vec::new());
    let mut timestamps = Vec::new();
    for (no, line) in text.lines().enumerate() {
        match parser_extended_wrapper(line) {
            ParserReturn::Data(tp, ts, Formula::Fact(pred, args)) => {
                let tp = tp as u64;
                if let Some(ts) = ts {
                    timestamps.push((tp, ts as u64));
                }
                let vals = args
                    .iter()
                    .map(|arg| match arg {
                        Arg::Cst(Constant::Str(s)) => s.clone(),
                        arg => arg.to_string(),
                    })
                    .collect();
                match pred.as_str() {
                    "A" => alpha.push((tp, vals)),
                    "B" => beta.push((tp, vals)),
                    _ => {}
                }
            }
            ParserReturn::Data(..) => {}
            ParserReturn::Timestamp(tp, ts) => timestamps.push((tp as u64, ts as u64)),
            ParserReturn::Elapsed(tp) => elapsed.push((tp as u64, tp as u64)),
            ParserReturn::Watermark(wm) if wm > 0 => elapsed.push((0, wm as u64 - 1)),
            ParserReturn::Watermark(_) => {}
            ParserReturn::Refused(why) => {
                eprintln!("error: {path}: cannot read line {}: `{line}`: {why}", no + 1);
                std::process::exit(2);
            }
            ParserReturn::Error(_) => {
                if !line.trim().is_empty() {
                    eprintln!("warning: {path}: cannot parse line {}: `{line}`", no + 1);
                }
            }
        }
    }
    timestamps.sort();
    timestamps.dedup_by_key(|(tp, _)| *tp);
    (alpha, beta, elapsed, timestamps)
}


// ---------------------------------------------------------------------------
// STEP 2: a temporal operator, which brings the DATING plane into scope.
//
// ONCE[0,b] B holds at tp x iff some j <= x carries B with ts(x) - ts(j) <= b.
// Windows live in TIMESTAMP space, so the operator needs tp -> ts, which is what
// ObservationSequence provides -- including for time-points it has never been
// told a timestamp for, which it returns as a BAND.
//
// THE BAND RULE, and why it is answerable here at all. A verdict at an undated
// time-point is emitted iff it holds for EVERY timestamp the band admits. That
// rule was not self-contained under a scalar time capability: "no timestamp will
// ever arrive below f" was observable only as the scalar floor, which a straggler
// pins at 0. Under an interval-ordered timestamp the TIME input holds per-island
// capabilities too, so "nothing can date this island any more" is simply a gap in
// the dating frontier -- the same mechanism that carries settledness. A band that
// no live dating interval covers is FINAL: if the verdict is not determined
// across it, it never will be.
struct OnceState {
    obs: ObservationSequence,
    occ: BTreeMap<u64, Vec<Vec<String>>>, // B occurrences by tp
    emitted: HashSet<(u64, String)>,
}

impl OnceState {
    fn new() -> Self {
        OnceState {
            obs: ObservationSequence::init(),
            occ: BTreeMap::new(),
            emitted: HashSet::new(),
        }
    }

    /// The verdict set at `x` for one CONCRETE timestamp of x.
    fn verdict_at_ts(&mut self, x: u64, ts_x: u64, b: u64) -> Vec<Vec<String>> {
        let lo_ts = ts_x.saturating_sub(b);
        // window low end: first tp whose ts >= ts_x - b, via the real bound query
        let lo_tp = match self.obs.associated_lower_bound_ts(lo_ts as usize) {
            InfinityIntervalsReturn::Literal(tp) => tp as u64,
            InfinityIntervalsReturn::Interval(tp, _) => tp as u64,
            InfinityIntervalsReturn::Empty => 0,
        };
        let mut out: Vec<Vec<String>> = Vec::new();
        for (_, tuples) in self.occ.range(lo_tp..=x) {
            for t in tuples {
                if !out.contains(t) {
                    out.push(t.clone());
                }
            }
        }
        out
    }

    /// The DETERMINED verdict set at `x`: what holds for every timestamp the
    /// band admits. An exactly dated tp has a one-point band, so this reduces to
    /// the ordinary computation.
    fn determined_at(&mut self, x: u64, b: u64) -> Vec<Vec<String>> {
        match self.obs.associated_interval_tp(x as usize) {
            InfinityIntervalsReturn::Literal(t) => self.verdict_at_ts(x, t as u64, b),
            InfinityIntervalsReturn::Interval(lo, hi) => {
                // determined = the intersection over the band's endpoints
                let a = self.verdict_at_ts(x, lo as u64, b);
                let c = self.verdict_at_ts(x, hi as u64, b);
                a.into_iter().filter(|t| c.contains(t)).collect()
            }
            InfinityIntervalsReturn::Empty => vec![],
        }
    }
}

/// Brute-force reference: the MFOTL definition, with UNDATED time-points handled
/// by exhausting their band rather than by any shortcut the operator uses.
///
/// An undated tp is bounded by its nearest dated neighbours, and its determined
/// verdict set is the INTERSECTION over every timestamp the band admits. The
/// operator intersects the two ENDPOINTS only; iterating the whole band here is
/// what makes this an independent check of that shortcut.
fn once_reference(dated: &[(u64, u64)], beta: &[Fact], b: u64, max_tp: u64) -> HashSet<(u64, String)> {
    let ts: HashMap<u64, u64> = dated.iter().copied().collect();
    let mut occ: BTreeMap<u64, Vec<String>> = BTreeMap::new();
    for (tp, tuple) in beta {
        occ.entry(*tp).or_default().push(format!("{:?}", tuple));
    }
    // verdict set at x given a concrete ts for x
    let verdict = |x: u64, ts_x: u64| -> HashSet<String> {
        let mut out = HashSet::new();
        for (j, tuples) in occ.iter() {
            if *j > x {
                break;
            }
            let Some(&ts_j) = ts.get(j) else { continue };
            if ts_x >= ts_j && ts_x - ts_j <= b {
                for t in tuples {
                    out.insert(t.clone());
                }
            }
        }
        out
    };
    let mut out = HashSet::new();
    for x in 0..=max_tp {
        let band: (u64, u64) = match ts.get(&x) {
            Some(&t) => (t, t),
            None => {
                let lo = (0..x).rev().find_map(|k| ts.get(&k).copied()).unwrap_or(0);
                let hi = match (x + 1..=max_tp).find_map(|k| ts.get(&k).copied()) {
                    Some(h) => h,
                    None => continue, // nothing above: not known to exist
                };
                (lo, hi)
            }
        };
        // determined = intersection over EVERY admissible timestamp
        let mut acc: Option<HashSet<String>> = None;
        for t in band.0..=band.1 {
            let v = verdict(x, t);
            acc = Some(match acc {
                None => v,
                Some(a) => a.intersection(&v).cloned().collect(),
            });
        }
        for t in acc.unwrap_or_default() {
            out.insert((x, t));
        }
    }
    out
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let islands = !args.iter().any(|a| a == "--floor");
    let fixture = args
        .iter()
        .position(|a| a == "--log")
        .and_then(|i| args.get(i + 1).cloned())
        .unwrap_or_else(|| "data/Regression/pf_straggler.csv".to_string());

    let (alpha, beta, elapsed, dated) = read_fixture(&fixture);

    // ---- STEP 2 mode: ONCE[0,b] over B, dating plane included -------------
    if args.iter().any(|a| a == "--chain") {
        let b_bound: u64 = args
            .iter()
            .position(|a| a == "--b")
            .and_then(|i| args.get(i + 1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(4);
        let collapse = args.iter().any(|a| a == "--collapse");
        run_chain(&alpha, &beta, &elapsed, &dated, b_bound, islands, collapse, &fixture);
        return;
    }
    if args.iter().any(|a| a == "--once-df") {
        let b_bound: u64 = args
            .iter()
            .position(|a| a == "--b")
            .and_then(|i| args.get(i + 1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(4);
        run_once_dataflow(&beta, &elapsed, &dated, b_bound, islands, &fixture);
        return;
    }
    if args.iter().any(|a| a == "--once") {
        let b_bound: u64 = args
            .iter()
            .position(|a| a == "--b")
            .and_then(|i| args.get(i + 1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(4);
        run_once(&beta, &elapsed, &dated, b_bound, islands, &fixture);
        return;
    }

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
            let (out, _out_stream) = builder.new_output::<Vec<(u64, String)>>();
            let mut out = OutputBuilder::from(out);

            builder.build(move |mut caps| {
                // A REAL output capability. Emitting at Rng(x,x) requires it to
                // cover x, which is precisely the risk the unit tests cannot see:
                // a gate that releases early is worthless if emission is still
                // serialised behind a floor.
                let mut out_cap = Some(caps.pop().expect("output capability"));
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

                    if frontiers.iter().all(|f| f.frontier().is_empty()) {
                        out_cap = None; // inputs drained: release, or the dataflow never ends
                    }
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
                                        let v = format!("{:?}", tuple);
                                        if let Some(c) = out_cap.as_ref() {
                                            out.activate()
                                                .session(&c.delayed(&Rng::at(tp as u64)))
                                                .give((tp as u64, v.clone()));
                                        }
                                        log_op.lock().unwrap().push((step, tp as u64, v));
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

fn run_once(
    beta: &[Fact],
    elapsed: &[(u64, u64)],
    dated: &[(u64, u64)],
    b: u64,
    islands: bool,
    fixture: &str,
) {
    let max_tp = beta.iter().map(|(tp, _)| *tp).max().unwrap_or(0);
    let reference = once_reference(dated, beta, b, max_tp);
    eprintln!(
        "# ONCE[0,{b}] mode={} fixture={fixture} beta={} dated_tps={} reference_verdicts={}",
        if islands { "islands" } else { "floor" },
        beta.len(),
        dated.len(),
        reference.len()
    );

    let mut st = OnceState::new();
    for (tp, ts) in dated {
        st.obs.insert(*tp as usize, *ts as usize);
    }
    for (tp, tuple) in beta {
        st.occ.entry(*tp).or_default().push(tuple.clone());
    }

    // The settled set evolves exactly as in step 1: the complement of the
    // elapsed markers. `islands` keeps the gaps, `floor` collapses to the
    // largest settled prefix, which a straggler pins at nothing.
    let mut elapsed_set: Vec<(u64, u64)> = Vec::new();
    let mut emitted_at: Vec<(usize, u64, String)> = Vec::new();

    for (step, (lo, hi)) in elapsed.iter().enumerate() {
        elapsed_set.push((*lo, *hi));
        elapsed_set.sort();

        let settled: Vec<(u64, u64)> = if islands {
            let mut merged: Vec<(u64, u64)> = Vec::new();
            for (l, h) in elapsed_set.iter() {
                match merged.last_mut() {
                    Some((_, e)) if *l <= *e + 1 => *e = (*e).max(*h),
                    _ => merged.push((*l, *h)),
                }
            }
            merged
        } else {
            // scalar floor: only the settled PREFIX counts
            let mut f = 0u64;
            let mut ivs = elapsed_set.clone();
            ivs.sort();
            for (l, h) in ivs {
                if l <= f {
                    f = f.max(h + 1);
                }
            }
            if f == 0 { vec![] } else { vec![(0, f - 1)] }
        };

        // release every position whose ONCE window is fully settled
        for x in 0..=max_tp {
            if settled.iter().all(|(l, h)| !(*l <= x && x <= *h)) {
                continue; // x itself not settled
            }
            let determined = st.determined_at(x, b);
            for t in determined {
                let key = (x, format!("{:?}", t));
                if st.emitted.insert(key.clone()) {
                    emitted_at.push((step, key.0, key.1));
                }
            }
        }
    }

    let produced: HashSet<(u64, String)> =
        emitted_at.iter().map(|(_, tp, t)| (*tp, t.clone())).collect();
    let missing = reference.difference(&produced).count();
    let spurious = produced.difference(&reference).count();
    let steps: Vec<usize> = emitted_at.iter().map(|(s, _, _)| *s).collect();
    println!(
        "# SUMMARY once mode={} emitted={} reference={} missing={} spurious={} first_step={} median_step={} last_step={}",
        if islands { "islands" } else { "floor" },
        produced.len(),
        reference.len(),
        missing,
        spurious,
        steps.iter().min().copied().unwrap_or(0),
        steps.get(steps.len() / 2).copied().unwrap_or(0),
        steps.iter().max().copied().unwrap_or(0)
    );
}

/// STEP 2b: ONCE inside a REAL timely dataflow, with BOTH planes live.
///
/// Step 1 proved the capability path delivers a gapped release end to end. Step 2
/// proved the band rule decides undated positions correctly, but as a simulation.
/// This is the first time both run together under scheduling, and the first test
/// of the claim that DATING-FINALITY is observable as the time input's frontier:
/// an undated position may be decided once nothing can date it any more, which
/// here is simply "no live dating interval covers it".
fn run_once_dataflow(
    beta: &[Fact],
    elapsed: &[(u64, u64)],
    dated: &[(u64, u64)],
    b: u64,
    islands: bool,
    fixture: &str,
) {
    let max_tp = beta.iter().map(|(tp, _)| *tp).max().unwrap_or(0);
    let reference = once_reference(dated, beta, b, max_tp);
    eprintln!(
        "# ONCE-DF[0,{b}] mode={} fixture={fixture} beta={} dated={} reference={}",
        if islands { "islands" } else { "floor" },
        beta.len(),
        dated.len(),
        reference.len()
    );

    let log: Arc<Mutex<Vec<(usize, u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let log_op = Arc::clone(&log);
    let step_ctr: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let step_op = Arc::clone(&step_ctr);

    let beta_v = beta.to_vec();
    let dated_v = dated.to_vec();
    let elapsed_v = elapsed.to_vec();

    timely::execute_directly(move |worker| {
        let ((mut b_in, b_cap), (mut t_in, t_cap)) = worker.dataflow::<Rng, _, _>(|scope| {
            let ((b_handle, b_cap), b_stream) = scope.new_unordered_input::<Fact>();
            let ((t_handle, t_cap), t_stream) = scope.new_unordered_input::<(u64, u64)>();

            let mut builder = OperatorBuilder::new("once-settled".to_string(), scope.clone());
            let mut b_input = builder.new_input(b_stream, Pipeline);
            let mut t_input = builder.new_input(t_stream, Pipeline);
            let (out, _out_stream) = builder.new_output::<Vec<(u64, String)>>();
            let mut out = OutputBuilder::from(out);

            builder.build(move |mut caps| {
                let mut out_cap = Some(caps.pop().expect("output capability"));
                let mut st = OnceState::new();
                move |frontiers| {
                    let step = *step_op.lock().unwrap();
                    t_input.for_each_time(|_t, data| {
                        for (tp, ts) in data.flat_map(|d| d.drain(..)) {
                            st.obs.insert(tp as usize, ts as usize);
                        }
                    });
                    b_input.for_each_time(|_t, data| {
                        for (tp, tuple) in data.flat_map(|d| d.drain(..)) {
                            st.occ.entry(tp).or_default().push(tuple);
                        }
                    });

                    if frontiers.iter().all(|f| f.frontier().is_empty()) {
                        out_cap = None;
                    }
                    // plane 1: settledness, from the DATA input's frontier
                    let live_data: Vec<Rng> = frontiers[0].frontier().iter().copied().collect();
                    // plane 2: dating-finality, from the TIME input's frontier
                    let live_dating: Vec<Rng> = frontiers[1].frontier().iter().copied().collect();

                    for x in 0..=max_tp {
                        if st.emitted.iter().any(|(tp, _)| *tp == x) {
                            continue;
                        }
                        // settled?
                        if live_data.iter().any(|r| r.covers(x)) {
                            continue;
                        }
                        // dated exactly, or its band final (nothing can date it)?
                        let exact = matches!(
                            st.obs.associated_interval_tp(x as usize),
                            InfinityIntervalsReturn::Literal(_)
                        );
                        if !exact && live_dating.iter().any(|r| r.covers(x)) {
                            continue; // band may still tighten
                        }
                        for t in st.determined_at(x, b) {
                            let key = (x, format!("{:?}", t));
                            if st.emitted.insert(key.clone()) {
                                // a REAL emission: the capability must cover tp x
                                if let Some(c) = out_cap.as_ref() {
                                    out.activate()
                                        .session(&c.delayed(&Rng::at(x)))
                                        .give((key.0, key.1.clone()));
                                }
                                log_op.lock().unwrap().push((step, key.0, key.1));
                            }
                        }
                    }
                }
            });
            ((b_handle, b_cap), (t_handle, t_cap))
        });

        for (tp, tuple) in beta_v.iter() {
            b_in.activate()
                .session(&b_cap.delayed(&Rng::at(*tp)))
                .give((*tp, tuple.clone()));
        }

        // Dating advances as a PREFIX (timestamps arrive with their facts), while
        // settledness has GAPS. That asymmetry is the realistic case and it is what
        // makes dating-finality usable: once the dating floor passes x, an undated
        // x can never be dated, so its band is final.
        let mut held_b: Vec<_> = vec![b_cap];
        let mut held_t: Vec<_> = vec![t_cap];
        let mut elapsed_set: Vec<(u64, u64)> = Vec::new();
        let mut fed = 0usize;

        for (step, (lo, hi)) in elapsed_v.iter().enumerate() {
            // feed every timestamp at or below this marker, then advance the
            // dating floor past it
            while fed < dated_v.len() && dated_v[fed].0 <= *hi {
                let (tp, ts) = dated_v[fed];
                t_in.activate()
                    .session(&held_t[0].delayed(&Rng::at(tp)))
                    .give((tp, ts));
                fed += 1;
            }
            let dating_floor = hi + 1;
            if let Some(c) = held_t
                .iter()
                .find(|c| c.time().less_equal(&Rng(dating_floor, TOP)))
            {
                held_t = vec![c.delayed(&Rng(dating_floor, TOP))];
            }

            elapsed_set.push((*lo, *hi));
            elapsed_set.sort();
            if islands {
                let mut pending: Vec<(u64, u64)> = Vec::new();
                let mut cursor = 0u64;
                for (l, h) in elapsed_set.iter() {
                    if *l > cursor {
                        pending.push((cursor, l - 1));
                    }
                    cursor = cursor.max(h + 1);
                }
                pending.push((cursor, TOP));
                let nh: Vec<_> = pending
                    .iter()
                    .filter_map(|(l, h)| {
                        let target = Rng(*l, *h);
                        held_b
                            .iter()
                            .find(|c| c.time().less_equal(&target))
                            .map(|c| c.delayed(&target))
                    })
                    .collect();
                if !nh.is_empty() {
                    held_b = nh;
                }
            }
            let _ = step;
            *step_ctr.lock().unwrap() += 1;
            worker.step();
        }
        drop(held_b);
        drop(held_t);
        for _ in 0..40 {
            *step_ctr.lock().unwrap() += 1;
            worker.step();
        }
    });

    let l = log.lock().unwrap();
    let produced: HashSet<(u64, String)> = l.iter().map(|(_, tp, t)| (*tp, t.clone())).collect();
    let steps: Vec<usize> = l.iter().map(|(s, _, _)| *s).collect();
    println!(
        "# SUMMARY once-df mode={} emitted={} reference={} missing={} spurious={} first_step={} median_step={} last_step={}",
        if islands { "islands" } else { "floor" },
        produced.len(),
        reference.len(),
        reference.difference(&produced).count(),
        produced.difference(&reference).count(),
        steps.iter().min().copied().unwrap_or(0),
        steps.get(steps.len() / 2).copied().unwrap_or(0),
        steps.iter().max().copied().unwrap_or(0)
    );
}

/// STEP 3: COMPOSITION. `A AND NOT (ONCE[0,b] B)` as a two-operator chain, where
/// the first operator's OUTPUT FRONTIER is the second operator's settledness.
///
/// This is where the previous design failed: only 3 of its 9 operators announced
/// their output settledness at all, so gaps died at every other boundary. Under an
/// interval-ordered timestamp the announcement IS the output frontier and timely
/// propagates it for free -- but only if the operator holds one capability per
/// island it still owes. Holding a SINGLE capability collapses its output frontier
/// to one interval, i.e. gaps in, prefix out, which `--collapse` demonstrates.
fn run_chain(
    alpha: &[Fact],
    beta: &[Fact],
    elapsed: &[(u64, u64)],
    dated: &[(u64, u64)],
    b: u64,
    islands: bool,
    collapse: bool,
    fixture: &str,
) {
    let max_tp = alpha
        .iter()
        .chain(beta.iter())
        .map(|(tp, _)| *tp)
        .max()
        .unwrap_or(0);

    // reference: A AND NOT (ONCE[0,b] B), from the MFOTL definition
    let once_ref = once_reference(dated, beta, b, max_tp);
    let mut reference: HashSet<(u64, String)> = HashSet::new();
    for (tp, tuple) in alpha {
        let key = format!("{:?}", tuple);
        if !once_ref.contains(&(*tp, key.clone())) {
            reference.insert((*tp, key));
        }
    }
    eprintln!(
        "# CHAIN A AND NOT(ONCE[0,{b}]) mode={} op1_caps={} fixture={fixture} reference={}",
        if islands { "islands" } else { "floor" },
        if collapse { "single" } else { "set" },
        reference.len()
    );

    let log: Arc<Mutex<Vec<(usize, u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let log_op = Arc::clone(&log);
    let step_ctr: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let step_1 = Arc::clone(&step_ctr);

    let (av, bv, dv, ev) = (
        alpha.to_vec(),
        beta.to_vec(),
        dated.to_vec(),
        elapsed.to_vec(),
    );

    timely::execute_directly(move |worker| {
        let ((mut a_in, a_cap), (mut b_in, b_cap), (mut t_in, t_cap)) =
            worker.dataflow::<Rng, _, _>(|scope| {
                let ((a_handle, a_cap), a_stream) = scope.new_unordered_input::<Fact>();
                let ((b_handle, b_cap), b_stream) = scope.new_unordered_input::<Fact>();
                let ((t_handle, t_cap), t_stream) = scope.new_unordered_input::<(u64, u64)>();

                // ---- operator 1: ONCE[0,b] B ------------------------------
                let mut b1 = OperatorBuilder::new("once".to_string(), scope.clone());
                let mut b_input = b1.new_input(b_stream, Pipeline);
                let mut t_input = b1.new_input(t_stream, Pipeline);
                let (o1, once_stream) = b1.new_output::<Vec<(u64, String)>>();
                let mut o1 = OutputBuilder::from(o1);
                b1.build(move |mut caps| {
                    let root = caps.pop().expect("op1 capability");
                    let mut owed: CapabilitySet<Rng> = CapabilitySet::from_elem(root);
                    let mut st = OnceState::new();
                    let mut decided: Vec<bool> = vec![false; (max_tp + 1) as usize];
                    move |frontiers| {
                        t_input.for_each_time(|_t, data| {
                            for (tp, ts) in data.flat_map(|d| d.drain(..)) {
                                st.obs.insert(tp as usize, ts as usize);
                            }
                        });
                        b_input.for_each_time(|_t, data| {
                            for (tp, tuple) in data.flat_map(|d| d.drain(..)) {
                                st.occ.entry(tp).or_default().push(tuple);
                            }
                        });
                        let live_data: Vec<Rng> =
                            frontiers[0].frontier().iter().copied().collect();
                        let live_dating: Vec<Rng> =
                            frontiers[1].frontier().iter().copied().collect();
                        let eos = frontiers.iter().all(|f| f.frontier().is_empty());

                        for x in 0..=max_tp {
                            if decided[x as usize] {
                                continue;
                            }
                            if !eos {
                                if live_data.iter().any(|r| r.covers(x)) {
                                    continue;
                                }
                                let exact = matches!(
                                    st.obs.associated_interval_tp(x as usize),
                                    InfinityIntervalsReturn::Literal(_)
                                );
                                if !exact && live_dating.iter().any(|r| r.covers(x)) {
                                    continue;
                                }
                            }
                            for t in st.determined_at(x, b) {
                                let v = format!("{:?}", t);
                                o1.activate()
                                    .session(&owed.delayed(&Rng::at(x)))
                                    .give((x, v));
                            }
                            decided[x as usize] = true;
                        }

                        // announce output settledness = drop the islands we owe
                        let mut still: Vec<(u64, u64)> = Vec::new();
                        for x in 0..=max_tp {
                            if !decided[x as usize] {
                                match still.last_mut() {
                                    Some((_, e)) if *e + 1 == x => *e = x,
                                    _ => still.push((x, x)),
                                }
                            }
                        }
                        if eos && still.is_empty() {
                            owed.downgrade(&[] as &[Rng]);
                        } else if collapse {
                            // CONTROL: one capability -> the output frontier is a
                            // single interval, so every gap above it is lost
                            let lo = still.first().map(|(l, _)| *l).unwrap_or(max_tp + 1);
                            owed.downgrade(&[Rng(lo, TOP)]);
                        } else {
                            let mut ivs: Vec<Rng> =
                                still.iter().map(|(l, h)| Rng(*l, *h)).collect();
                            ivs.push(Rng(max_tp + 1, TOP));
                            owed.downgrade(&ivs);
                        }
                    }
                });

                // ---- operator 2: A AND NOT <op1 output> -------------------
                let mut b2 = OperatorBuilder::new("anti-join".to_string(), scope.clone());
                let mut a_input = b2.new_input(a_stream, Pipeline);
                let mut n_input = b2.new_input(once_stream, Pipeline);
                let (o2, _out) = b2.new_output::<Vec<(u64, String)>>();
                let mut o2 = OutputBuilder::from(o2);
                b2.build(move |mut caps| {
                    let mut cap = Some(caps.pop().expect("op2 capability"));
                    let mut alphas: HashMap<Vec<String>, Box<dyn AntiSatisfactionSequenceAlpha>> =
                        HashMap::new();
                    let mut negs: HashMap<String, Vec<u64>> = HashMap::new();
                    move |frontiers| {
                        let step = *step_1.lock().unwrap();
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
                        n_input.for_each_time(|_t, data| {
                            for (tp, v) in data.flat_map(|d| d.drain(..)) {
                                negs.entry(v).or_default().push(tp);
                            }
                        });
                        if frontiers.iter().all(|f| f.frontier().is_empty()) {
                            cap = None;
                        }
                        // THE COMPOSITION POINT: settledness of the negated side
                        // read straight off operator 1's OUTPUT frontier
                        let live: Vec<Rng> = frontiers[1].frontier().iter().copied().collect();
                        let settled = settled_set_of_rng(&live, max_tp);
                        if settled.is_empty() {
                            return;
                        }
                        for (tuple, state) in alphas.iter_mut() {
                            let key = format!("{:?}", tuple);
                            for r in state.insert_alpha(vec![], BetaFrontierInfo::Elapsed(&settled))
                            {
                                let (lo, hi) = match r {
                                    TransmissionRange::Single(a) => (a, a),
                                    TransmissionRange::Multiple(a, b) => (a, b),
                                };
                                for tp in lo..=hi {
                                    let killed = negs
                                        .get(&key)
                                        .map(|v| v.contains(&(tp as u64)))
                                        .unwrap_or(false);
                                    if !killed {
                                        if let Some(c) = cap.as_ref() {
                                            o2.activate()
                                                .session(&c.delayed(&Rng::at(tp as u64)))
                                                .give((tp as u64, key.clone()));
                                        }
                                        log_op.lock().unwrap().push((step, tp as u64, key.clone()));
                                    }
                                }
                            }
                        }
                    }
                });

                ((a_handle, a_cap), (b_handle, b_cap), (t_handle, t_cap))
            });

        for (tp, tuple) in av.iter() {
            a_in.activate()
                .session(&a_cap.delayed(&Rng::at(*tp)))
                .give((*tp, tuple.clone()));
        }
        for (tp, tuple) in bv.iter() {
            b_in.activate()
                .session(&b_cap.delayed(&Rng::at(*tp)))
                .give((*tp, tuple.clone()));
        }
        drop(a_cap);

        let mut held_b: Vec<_> = vec![b_cap];
        let mut held_t: Vec<_> = vec![t_cap];
        let mut es: Vec<(u64, u64)> = Vec::new();
        let mut fed = 0usize;
        let mut peak_islands = 0usize;
        for (lo, hi) in ev.iter() {
            while fed < dv.len() && dv[fed].0 <= *hi {
                let (tp, ts) = dv[fed];
                t_in.activate()
                    .session(&held_t[0].delayed(&Rng::at(tp)))
                    .give((tp, ts));
                fed += 1;
            }
            if let Some(c) = held_t.iter().find(|c| c.time().less_equal(&Rng(hi + 1, TOP))) {
                held_t = vec![c.delayed(&Rng(hi + 1, TOP))];
            }
            es.push((*lo, *hi));
            es.sort();
            if islands {
                let mut pending: Vec<(u64, u64)> = Vec::new();
                let mut cursor = 0u64;
                for (l, h) in es.iter() {
                    if *l > cursor {
                        pending.push((cursor, l - 1));
                    }
                    cursor = cursor.max(h + 1);
                }
                pending.push((cursor, TOP));
                peak_islands = peak_islands.max(pending.len());
                let nh: Vec<_> = pending
                    .iter()
                    .filter_map(|(l, h)| {
                        let target = Rng(*l, *h);
                        held_b
                            .iter()
                            .find(|c| c.time().less_equal(&target))
                            .map(|c| c.delayed(&target))
                    })
                    .collect();
                if !nh.is_empty() {
                    held_b = nh;
                }
            }
            *step_ctr.lock().unwrap() += 1;
            worker.step();
        }
        eprintln!("# peak_islands={peak_islands}");
        drop(held_b);
        drop(held_t);
        for _ in 0..60 {
            *step_ctr.lock().unwrap() += 1;
            worker.step();
        }
    });

    let l = log.lock().unwrap();
    let produced: HashSet<(u64, String)> = l.iter().map(|(_, tp, t)| (*tp, t.clone())).collect();
    let steps: Vec<usize> = l.iter().map(|(s, _, _)| *s).collect();
    println!(
        "# SUMMARY chain mode={} op1_caps={} emitted={} reference={} missing={} spurious={} first_step={} median_step={} last_step={}",
        if islands { "islands" } else { "floor" },
        if collapse { "single" } else { "set" },
        produced.len(),
        reference.len(),
        reference.difference(&produced).count(),
        produced.difference(&reference).count(),
        steps.iter().min().copied().unwrap_or(0),
        steps.get(steps.len() / 2).copied().unwrap_or(0),
        steps.iter().max().copied().unwrap_or(0)
    );
}
